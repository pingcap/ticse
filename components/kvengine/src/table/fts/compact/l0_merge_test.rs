// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{collections::HashSet, io::Cursor};

use anyhow::Result;
use bytes::Bytes;
use clara_fts::{
    test_util::{make_unscored_query, PlainFtsQueryInfo},
    IndexReader, IndexWriterInMemory, MergedFileAsDirectory,
};

use super::{lp_key, merge_fts_l0_l1, PackedFileMergeOpt};
use crate::{
    ia::manager::tests::IaFileTester,
    table::fts::{
        dedicated_file::{DedicatedFile, DedicatedFileBuilderOptions, EDedicatedFile},
        iter::{IntPk, OrderedPkIterator, PkReader, PkType},
        packed_file::{EPackedFileLp, PackedFile, PackedFileBuilder, PackedFileBuilderOptions},
    },
};

/// Helper to create a PackedFile from builder operations.
/// Returns both the guard and the PackedFile - the guard MUST be kept alive.
async fn build_packed_file<F>(build_fn: F) -> Result<(IaFileTester, PackedFile<()>)>
where
    F: FnOnce(&mut PackedFileBuilder<Cursor<&mut Vec<u8>>>) -> Result<()>,
{
    let mut buffer = Vec::new();
    {
        let mut builder = PackedFileBuilder::new(
            Cursor::new(&mut buffer),
            PackedFileBuilderOptions::default(),
        );
        build_fn(&mut builder)?;
        builder.finish()?;
    }
    let (guard, packed_file) = PackedFile::from_buffer(&buffer).await?;
    Ok((guard, packed_file))
}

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

fn merge_opt() -> PackedFileMergeOpt {
    PackedFileMergeOpt {
        max_pack_file_size: 96 * 1024 * 1024,
        min_l2_lp_size: 64 * 1024 * 1024,
        pack_opt: PackedFileBuilderOptions::default(),
        ded_opt: DedicatedFileBuilderOptions::default(),
    }
}

fn tracked(pairs: &[(i64, i64)]) -> HashSet<(i64, i64)> {
    pairs.iter().copied().collect()
}

fn index_doc_count(index_bytes: &Bytes) -> Result<u32> {
    let directory = MergedFileAsDirectory::from_bytes(index_bytes.clone())?;
    let index = tantivy::Index::open(directory)?;
    let reader = index.reader()?;
    Ok(reader.searcher().num_docs() as u32)
}

fn search_doc_ids(index_bytes: &Bytes, term: &str) -> Result<Vec<u32>> {
    let reader = IndexReader::new_bytes(index_bytes.clone())?;
    let mut info = PlainFtsQueryInfo::default();
    info.query = term.to_owned();
    let query = make_unscored_query(&info);
    let mut results = Vec::new();
    reader.search(&query, &mut results)?;
    Ok(results.into_iter().map(|r| r.doc_id).collect())
}

#[tokio::test]
async fn merge_empty_sources() -> Result<()> {
    let existing = HashSet::new();
    let tracked = HashSet::new();
    let outputs = merge_fts_l0_l1(&[], merge_opt(), 0, &existing, &tracked).await?;
    assert!(outputs.l1_files.is_empty());
    assert!(outputs.l2_files.is_empty());
    Ok(())
}

#[tokio::test]
async fn merge_single_source() -> Result<()> {
    let lp1 = lp_key(10, 1);
    let lp2 = lp_key(10, 2);
    let (_guard, file) = build_packed_file(|builder| {
        builder.start_lp(10, 1, true, &lp1)?;
        builder.add_pk_int(10, 100, false)?;
        let index = build_tantivy_index(&["doc10"])?;
        builder.set_tantivy_index(&index)?;
        builder.finish_lp()?;

        builder.start_lp(10, 2, true, &lp2)?;
        builder.add_pk_int(20, 200, false)?;
        let index = build_tantivy_index(&["doc20"])?;
        builder.set_tantivy_index(&index)?;
        builder.finish_lp()?;
        Ok(())
    })
    .await?;

    let existing = HashSet::new();
    let tracked = tracked(&[(10, 1), (10, 2)]);
    let outputs = merge_fts_l0_l1(&[file], merge_opt(), 0, &existing, &tracked).await?;
    assert_eq!(outputs.l1_files.len(), 1);
    assert!(outputs.l2_files.is_empty());

    let super::L1FileOutput { data, summary } = &outputs.l1_files[0];
    assert_eq!(summary.props.get_total_lps(), 2);

    let (_out_guard, merged) = PackedFile::from_buffer(data.as_ref()).await?;
    let mut iter = merged.lp_iter()?;

    let lp = iter.next_lp().await?.unwrap();
    let lp_int = lp.as_int_lp().unwrap();
    assert_eq!(lp_int.lp_key().as_ref(), &lp1[..]);
    assert_eq!(lp_int.props().get_n_pk(), 1);
    assert_eq!(index_doc_count(lp_int.tantivy_index_data())?, 1);
    assert_eq!(
        search_doc_ids(lp_int.tantivy_index_data(), "doc10")?,
        vec![0]
    );

    let lp = iter.next_lp().await?.unwrap();
    let lp_int = lp.as_int_lp().unwrap();
    assert_eq!(lp_int.lp_key().as_ref(), &lp2[..]);
    assert_eq!(lp_int.props().get_n_pk(), 1);
    assert_eq!(index_doc_count(lp_int.tantivy_index_data())?, 1);
    assert_eq!(
        search_doc_ids(lp_int.tantivy_index_data(), "doc20")?,
        vec![0]
    );

    assert!(iter.next_lp().await?.is_none());
    Ok(())
}

#[tokio::test]
async fn merge_skips_untracked_indexes() -> Result<()> {
    let lp1 = lp_key(20, 1);
    let lp2 = lp_key(20, 2);
    let (_guard, file) = build_packed_file(|builder| {
        builder.start_lp(20, 1, true, &lp1)?;
        builder.add_pk_int(10, 100, false)?;
        let index = build_tantivy_index(&["keep"])?;
        builder.set_tantivy_index(&index)?;
        builder.finish_lp()?;

        builder.start_lp(20, 2, true, &lp2)?;
        builder.add_pk_int(20, 200, false)?;
        let index = build_tantivy_index(&["drop"])?;
        builder.set_tantivy_index(&index)?;
        builder.finish_lp()?;
        Ok(())
    })
    .await?;

    let existing = HashSet::new();
    let tracked = tracked(&[(20, 1)]);
    let outputs = merge_fts_l0_l1(&[file], merge_opt(), 0, &existing, &tracked).await?;
    assert_eq!(outputs.l1_files.len(), 1);

    let super::L1FileOutput { data, .. } = &outputs.l1_files[0];
    let (_guard_out, merged) = PackedFile::from_buffer(data.as_ref()).await?;
    let mut iter = merged.lp_iter()?;
    let lp = iter.next_lp().await?.unwrap();
    let lp = lp.as_int_lp().unwrap();
    assert_eq!(lp.props().get_index_id(), 1);
    assert!(iter.next_lp().await?.is_none());
    Ok(())
}

#[tokio::test]
async fn merge_skips_untracked_even_if_large() -> Result<()> {
    let lp = lp_key(21, 1);
    let (_guard, file) = build_packed_file(|builder| {
        builder.start_lp(21, 1, true, &lp)?;
        builder.add_pk_int(1, 100, false)?;
        builder.add_pk_int(2, 90, false)?;
        builder.add_pk_int(3, 80, false)?;
        let index = build_tantivy_index(&["x", "y", "z"])?;
        builder.set_tantivy_index(&index)?;
        builder.finish_lp()?;
        Ok(())
    })
    .await?;

    let existing = HashSet::new();
    let tracked = HashSet::new();
    let mut opt = merge_opt();
    opt.min_l2_lp_size = 0; // Would normally force L2 promotion.
    let outputs = merge_fts_l0_l1(&[file], opt, 0, &existing, &tracked).await?;
    assert!(outputs.l1_files.is_empty());
    assert!(outputs.l2_files.is_empty());
    Ok(())
}

#[tokio::test]
async fn merge_skips_untracked_even_if_existing_l2() -> Result<()> {
    let lp = lp_key(22, 1);
    let (_guard, file) = build_packed_file(|builder| {
        builder.start_lp(22, 1, true, &lp)?;
        builder.add_pk_int(1, 100, false)?;
        builder.add_pk_int(2, 90, false)?;
        let index = build_tantivy_index(&["doc"])?;
        builder.set_tantivy_index(&index)?;
        builder.finish_lp()?;
        Ok(())
    })
    .await?;

    let mut existing = HashSet::new();
    existing.insert(lp.to_vec());
    let tracked = HashSet::new();

    let outputs = merge_fts_l0_l1(&[file], merge_opt(), 0, &existing, &tracked).await?;
    assert!(outputs.l1_files.is_empty());
    assert!(outputs.l2_files.is_empty());
    Ok(())
}

#[tokio::test]
async fn merge_multiple_files_multiple_lps_preserve_order() -> Result<()> {
    let lp1 = lp_key(1, 1);
    let lp2 = lp_key(1, 2);
    let lp3 = lp_key(1, 3);
    let lp4 = lp_key(2, 1);

    let (_guard1, file1) = build_packed_file(|builder| {
        builder.start_lp(1, 1, true, &lp1)?;
        builder.add_pk_int(11, 100, false)?;
        let index = build_tantivy_index(&["lp1doc"])?;
        builder.set_tantivy_index(&index)?;
        builder.finish_lp()?;

        builder.start_lp(1, 3, true, &lp3)?;
        builder.add_pk_int(33, 300, false)?;
        let index = build_tantivy_index(&["lp3doc"])?;
        builder.set_tantivy_index(&index)?;
        builder.finish_lp()?;
        Ok(())
    })
    .await?;

    let (_guard2, file2) = build_packed_file(|builder| {
        builder.start_lp(1, 2, true, &lp2)?;
        builder.add_pk_int(22, 200, false)?;
        let index = build_tantivy_index(&["lp2doc"])?;
        builder.set_tantivy_index(&index)?;
        builder.finish_lp()?;

        builder.start_lp(2, 1, true, &lp4)?;
        builder.add_pk_int(44, 400, false)?;
        let index = build_tantivy_index(&["lp4doc"])?;
        builder.set_tantivy_index(&index)?;
        builder.finish_lp()?;
        Ok(())
    })
    .await?;

    let existing = HashSet::new();
    let tracked = tracked(&[(1, 1), (1, 2), (1, 3), (2, 1)]);
    let outputs = merge_fts_l0_l1(&[file1, file2], merge_opt(), 0, &existing, &tracked).await?;
    assert_eq!(outputs.l1_files.len(), 1);
    assert!(outputs.l2_files.is_empty());

    let super::L1FileOutput { data, summary } = &outputs.l1_files[0];
    assert_eq!(summary.props.get_total_lps(), 4);

    let (_guard_out, merged) = PackedFile::from_buffer(data.as_ref()).await?;
    let mut iter = merged.lp_iter()?;

    let expected = [
        (lp1, "lp1doc"),
        (lp2, "lp2doc"),
        (lp3, "lp3doc"),
        (lp4, "lp4doc"),
    ];

    for (expected_lp, term) in expected {
        let lp = iter.next_lp().await?.expect("expected LP");
        let lp = lp.as_int_lp().unwrap();
        assert_eq!(lp.lp_key().as_ref(), expected_lp.as_slice());
        assert_eq!(lp.props().get_n_pk(), 1);
        assert_eq!(index_doc_count(lp.tantivy_index_data())?, 1);
        assert_eq!(search_doc_ids(lp.tantivy_index_data(), term)?, vec![0]);
    }

    assert!(iter.next_lp().await?.is_none());
    Ok(())
}

#[tokio::test]
async fn merge_multi_source_int_pk_merges_versions() -> Result<()> {
    let lp = lp_key(1, 99);

    let (_guard1, file1) = build_packed_file(|builder| {
        builder.start_lp(1, 99, true, &lp)?;
        builder.add_pk_int(10, 300, false)?;
        builder.add_pk_int(10, 100, true)?;
        builder.add_pk_int(30, 200, false)?;
        let index = build_tantivy_index(&["pk10v300", "pk10v100", "pk30v200"])?;
        builder.set_tantivy_index(&index)?;
        builder.finish_lp()?;
        Ok(())
    })
    .await?;

    let (_guard2, file2) = build_packed_file(|builder| {
        builder.start_lp(1, 99, true, &lp)?;
        builder.add_pk_int(10, 250, false)?;
        builder.add_pk_int(20, 220, false)?;
        let index = build_tantivy_index(&["pk10v250", "pk20v220"])?;
        builder.set_tantivy_index(&index)?;
        builder.finish_lp()?;
        Ok(())
    })
    .await?;

    let existing = HashSet::new();
    let tracked = tracked(&[(1, 99)]);
    let outputs = merge_fts_l0_l1(&[file1, file2], merge_opt(), 0, &existing, &tracked).await?;
    assert_eq!(outputs.l1_files.len(), 1);
    assert!(outputs.l2_files.is_empty());

    let super::L1FileOutput { data, .. } = &outputs.l1_files[0];
    let (_guard_out, merged) = PackedFile::from_buffer(data.as_ref()).await?;
    let lp = merged.get_logical_partition(&lp).await?.unwrap();

    let lp = lp.as_int_lp().unwrap();
    assert_eq!(lp.props().get_n_pk(), 5);
    assert_eq!(index_doc_count(lp.tantivy_index_data())?, 5);

    let mut iter = lp.pk_iter()?;
    let mut entries = Vec::new();
    while let Some((pk, version, delete_mark)) = iter.next().await? {
        entries.push((IntPk::decode(pk.as_ref())?, version, delete_mark != 0));
    }
    assert_eq!(
        entries,
        vec![
            (10, 300, false),
            (10, 250, false),
            (10, 100, true),
            (20, 220, false),
            (30, 200, false)
        ]
    );

    assert_eq!(
        search_doc_ids(lp.tantivy_index_data(), "pk10v300")?,
        vec![0]
    );
    assert_eq!(
        search_doc_ids(lp.tantivy_index_data(), "pk10v250")?,
        vec![1]
    );
    assert_eq!(
        search_doc_ids(lp.tantivy_index_data(), "pk10v100")?,
        vec![2]
    );
    assert_eq!(
        search_doc_ids(lp.tantivy_index_data(), "pk20v220")?,
        vec![3]
    );
    assert_eq!(
        search_doc_ids(lp.tantivy_index_data(), "pk30v200")?,
        vec![4]
    );

    Ok(())
}

#[tokio::test]
async fn merge_filters_tombstones_with_safe_ts() -> Result<()> {
    let lp = lp_key(3, 1);

    let (_guard1, file1) = build_packed_file(|builder| {
        builder.start_lp(3, 1, true, &lp)?;
        builder.add_pk_int(10, 300, false)?;
        builder.add_pk_int(10, 150, true)?;
        let index = build_tantivy_index(&["pk10v300", "pk10deleted"])?;
        builder.set_tantivy_index(&index)?;
        builder.finish_lp()?;
        Ok(())
    })
    .await?;

    let (_guard2, file2) = build_packed_file(|builder| {
        builder.start_lp(3, 1, true, &lp)?;
        builder.add_pk_int(20, 220, false)?;
        let index = build_tantivy_index(&["pk20v220"])?;
        builder.set_tantivy_index(&index)?;
        builder.finish_lp()?;
        Ok(())
    })
    .await?;

    let existing = HashSet::new();
    let tracked = tracked(&[(3, 1)]);
    let outputs = merge_fts_l0_l1(&[file1, file2], merge_opt(), 200, &existing, &tracked).await?;
    assert_eq!(outputs.l1_files.len(), 1);
    assert!(outputs.l2_files.is_empty());

    let super::L1FileOutput { data, .. } = &outputs.l1_files[0];
    let (_guard_out, merged) = PackedFile::from_buffer(data.as_ref()).await?;
    let lp = merged.get_logical_partition(&lp).await?.unwrap();
    let lp = lp.as_int_lp().unwrap();

    assert_eq!(lp.props().get_n_pk(), 2);
    assert_eq!(index_doc_count(lp.tantivy_index_data())?, 2);

    let mut iter = lp.pk_iter()?;
    let mut entries = Vec::new();
    while let Some((pk, version, delete_mark)) = iter.next().await? {
        entries.push((IntPk::decode(pk.as_ref())?, version, delete_mark != 0));
    }
    assert_eq!(entries, vec![(10, 300, false), (20, 220, false)]);

    assert_eq!(
        search_doc_ids(lp.tantivy_index_data(), "pk10v300")?,
        vec![0]
    );
    assert!(search_doc_ids(lp.tantivy_index_data(), "pk10deleted")?.is_empty());
    assert_eq!(
        search_doc_ids(lp.tantivy_index_data(), "pk20v220")?,
        vec![1]
    );

    Ok(())
}

#[tokio::test]
async fn merge_preserves_last_alive_version_below_safe_ts() -> Result<()> {
    let lp = lp_key(3, 2);

    let (_guard, file) = build_packed_file(|builder| {
        builder.start_lp(3, 2, true, &lp)?;
        builder.add_pk_int(10, 100, false)?;
        builder.add_pk_int(10, 95, false)?;
        builder.add_pk_int(10, 80, false)?;
        builder.add_pk_int(10, 75, false)?;
        builder.add_pk_int(10, 70, false)?;
        builder.add_pk_int(20, 90, false)?;
        builder.add_pk_int(20, 83, false)?;
        builder.add_pk_int(20, 60, false)?;
        let index = build_tantivy_index(&[
            "pk10v100", "pk10v95", "pk10v80", "pk10v75", "pk10v70", "pk20v90", "pk20v83", "pk20v60",
        ])?;
        builder.set_tantivy_index(&index)?;
        builder.finish_lp()?;
        Ok(())
    })
    .await?;

    let existing = HashSet::new();
    let tracked = tracked(&[(3, 2)]);
    let outputs = merge_fts_l0_l1(&[file], merge_opt(), 85, &existing, &tracked).await?;
    assert_eq!(outputs.l1_files.len(), 1);
    assert!(outputs.l2_files.is_empty());

    let super::L1FileOutput { data, .. } = &outputs.l1_files[0];
    let (_guard_out, merged) = PackedFile::from_buffer(data.as_ref()).await?;
    let lp = merged.get_logical_partition(&lp).await?.unwrap();
    let lp = lp.as_int_lp().unwrap();

    assert_eq!(lp.props().get_n_pk(), 5);
    assert_eq!(index_doc_count(lp.tantivy_index_data())?, 5);

    let mut iter = lp.pk_iter()?;
    let mut entries = Vec::new();
    while let Some((pk, version, delete_mark)) = iter.next().await? {
        entries.push((IntPk::decode(pk.as_ref())?, version, delete_mark != 0));
    }
    assert_eq!(
        entries,
        vec![
            (10, 100, false),
            (10, 95, false),
            (10, 80, false),
            (20, 90, false),
            (20, 83, false),
        ]
    );

    assert_eq!(
        search_doc_ids(lp.tantivy_index_data(), "pk10v100")?,
        vec![0]
    );
    assert_eq!(search_doc_ids(lp.tantivy_index_data(), "pk10v95")?, vec![1]);
    assert_eq!(search_doc_ids(lp.tantivy_index_data(), "pk10v80")?, vec![2]);
    assert!(search_doc_ids(lp.tantivy_index_data(), "pk10v75")?.is_empty());
    assert!(search_doc_ids(lp.tantivy_index_data(), "pk10v70")?.is_empty());
    assert_eq!(search_doc_ids(lp.tantivy_index_data(), "pk20v90")?, vec![3]);
    assert_eq!(search_doc_ids(lp.tantivy_index_data(), "pk20v83")?, vec![4]);
    assert!(search_doc_ids(lp.tantivy_index_data(), "pk20v60")?.is_empty());

    Ok(())
}

#[tokio::test]
async fn merge_drops_versions_after_tombstone_below_safe_ts() -> Result<()> {
    let lp = lp_key(3, 3);

    let (_guard, file) = build_packed_file(|builder| {
        builder.start_lp(3, 3, true, &lp)?;
        builder.add_pk_int(10, 100, false)?;
        builder.add_pk_int(10, 95, false)?;
        builder.add_pk_int(10, 80, true)?;
        builder.add_pk_int(10, 75, false)?;
        builder.add_pk_int(10, 70, false)?;
        builder.add_pk_int(20, 90, false)?;
        builder.add_pk_int(20, 82, false)?;
        builder.add_pk_int(20, 70, false)?;
        let index = build_tantivy_index(&[
            "pk10v100",
            "pk10v95",
            "pk10deleted80",
            "pk10v75",
            "pk10v70",
            "pk20v90",
            "pk20v82",
            "pk20v70",
        ])?;
        builder.set_tantivy_index(&index)?;
        builder.finish_lp()?;
        Ok(())
    })
    .await?;

    let existing = HashSet::new();
    let tracked = tracked(&[(3, 3)]);
    let outputs = merge_fts_l0_l1(&[file], merge_opt(), 85, &existing, &tracked).await?;
    assert_eq!(outputs.l1_files.len(), 1);
    assert!(outputs.l2_files.is_empty());

    let super::L1FileOutput { data, .. } = &outputs.l1_files[0];
    let (_guard_out, merged) = PackedFile::from_buffer(data.as_ref()).await?;
    let lp = merged.get_logical_partition(&lp).await?.unwrap();
    let lp = lp.as_int_lp().unwrap();

    assert_eq!(lp.props().get_n_pk(), 4);
    assert_eq!(index_doc_count(lp.tantivy_index_data())?, 4);

    let mut iter = lp.pk_iter()?;
    let mut entries = Vec::new();
    while let Some((pk, version, delete_mark)) = iter.next().await? {
        entries.push((IntPk::decode(pk.as_ref())?, version, delete_mark != 0));
    }
    assert_eq!(
        entries,
        vec![
            (10, 100, false),
            (10, 95, false),
            (20, 90, false),
            (20, 82, false),
        ]
    );

    assert_eq!(
        search_doc_ids(lp.tantivy_index_data(), "pk10v100")?,
        vec![0]
    );
    assert_eq!(search_doc_ids(lp.tantivy_index_data(), "pk10v95")?, vec![1]);
    assert!(search_doc_ids(lp.tantivy_index_data(), "pk10deleted80")?.is_empty());
    assert!(search_doc_ids(lp.tantivy_index_data(), "pk10v75")?.is_empty());
    assert!(search_doc_ids(lp.tantivy_index_data(), "pk10v70")?.is_empty());
    assert_eq!(search_doc_ids(lp.tantivy_index_data(), "pk20v90")?, vec![2]);
    assert_eq!(search_doc_ids(lp.tantivy_index_data(), "pk20v82")?, vec![3]);
    assert!(search_doc_ids(lp.tantivy_index_data(), "pk20v70")?.is_empty());

    Ok(())
}

#[tokio::test]
async fn merge_single_lp_partial_safe_ts_filter() -> Result<()> {
    let lp = lp_key(4, 1);

    let (_guard, file) = build_packed_file(|builder| {
        builder.start_lp(4, 1, true, &lp)?;
        builder.add_pk_int(100, 500, false)?;
        builder.add_pk_int(100, 100, true)?;
        let index = build_tantivy_index(&["alive", "tombstone"])?;
        builder.set_tantivy_index(&index)?;
        builder.finish_lp()?;
        Ok(())
    })
    .await?;

    let existing = HashSet::new();
    let tracked = tracked(&[(4, 1)]);
    let outputs = merge_fts_l0_l1(&[file], merge_opt(), 200, &existing, &tracked).await?;
    assert_eq!(outputs.l1_files.len(), 1);
    assert!(outputs.l2_files.is_empty());

    let super::L1FileOutput { data, .. } = &outputs.l1_files[0];
    let (_guard_out, merged) = PackedFile::from_buffer(data.as_ref()).await?;
    let lp = merged.get_logical_partition(&lp).await?.unwrap();
    let lp = lp.as_int_lp().unwrap();

    assert_eq!(lp.props().get_n_pk(), 1);
    assert_eq!(index_doc_count(lp.tantivy_index_data())?, 1);

    let mut iter = lp.pk_iter()?;
    let mut entries = Vec::new();
    while let Some((pk, version, delete_mark)) = iter.next().await? {
        entries.push((IntPk::decode(pk.as_ref())?, version, delete_mark != 0));
    }
    assert_eq!(entries, vec![(100, 500, false)]);

    assert_eq!(search_doc_ids(lp.tantivy_index_data(), "alive")?, vec![0]);
    assert!(search_doc_ids(lp.tantivy_index_data(), "tombstone")?.is_empty());

    Ok(())
}

#[tokio::test]
async fn merge_single_lp_all_filtered_by_safe_ts() -> Result<()> {
    let lp = lp_key(4, 2);

    let (_guard, file) = build_packed_file(|builder| {
        builder.start_lp(4, 2, true, &lp)?;
        builder.add_pk_int(200, 150, true)?;
        let index = build_tantivy_index(&["only_tombstone"])?;
        builder.set_tantivy_index(&index)?;
        builder.finish_lp()?;
        Ok(())
    })
    .await?;

    let existing = HashSet::new();
    let tracked = tracked(&[(4, 2)]);
    let outputs = merge_fts_l0_l1(&[file], merge_opt(), 200, &existing, &tracked).await?;
    assert!(outputs.l1_files.is_empty());
    assert!(outputs.l2_files.is_empty());
    Ok(())
}

#[tokio::test]
async fn merge_promotes_large_lp_to_l2() -> Result<()> {
    let lp = lp_key(6, 1);
    let (_guard, file) = build_packed_file(|builder| {
        builder.start_lp(6, 1, true, &lp)?;
        builder.add_pk_int(1, 100, false)?;
        builder.add_pk_int(2, 90, false)?;
        let index = build_tantivy_index(&["doc1", "doc2"])?;
        builder.set_tantivy_index(&index)?;
        builder.finish_lp()?;
        Ok(())
    })
    .await?;

    let mut opt = merge_opt();
    opt.min_l2_lp_size = 0; // Force promotion for any LP.
    let existing = HashSet::new();
    let tracked = tracked(&[(6, 1)]);
    let outputs = merge_fts_l0_l1(&[file], opt, 0, &existing, &tracked).await?;

    assert!(outputs.l1_files.is_empty());
    assert_eq!(outputs.l2_files.len(), 1);

    let l2 = &outputs.l2_files[0];
    assert_eq!(l2.lp_key.as_ref(), lp.as_slice());
    assert_eq!(l2.summary.props.get_lp_key(), lp.to_vec());

    let (_tester, dedicated) = DedicatedFile::from_buffer(l2.data.as_ref()).await?;
    match dedicated {
        EDedicatedFile::Int(file) => {
            assert_eq!(file.props().get_lp_key(), lp.to_vec());
            assert_eq!(file.props().get_is_int_handle(), true);
        }
        _ => panic!("expected Int dedicated file"),
    }

    Ok(())
}

#[tokio::test]
async fn merge_routes_existing_l2_lp_to_dedicated() -> Result<()> {
    let lp = lp_key(6, 2);
    let (_guard, file) = build_packed_file(|builder| {
        builder.start_lp(6, 2, true, &lp)?;
        builder.add_pk_int(10, 50, false)?;
        builder.add_pk_int(20, 40, false)?;
        let index = build_tantivy_index(&["doc10", "doc20"])?;
        builder.set_tantivy_index(&index)?;
        builder.finish_lp()?;
        Ok(())
    })
    .await?;

    let mut existing = HashSet::new();
    existing.insert(lp.to_vec());

    let tracked = tracked(&[(6, 2)]);
    let outputs = merge_fts_l0_l1(&[file], merge_opt(), 0, &existing, &tracked).await?;
    assert!(outputs.l1_files.is_empty());
    assert_eq!(outputs.l2_files.len(), 1);

    let l2 = &outputs.l2_files[0];
    assert_eq!(l2.lp_key.as_ref(), lp.as_slice());
    Ok(())
}

#[tokio::test]
async fn merge_multi_source_common_pk_merges_lexicographically() -> Result<()> {
    let lp = lp_key(2, 3);

    let (_guard1, file1) = build_packed_file(|builder| {
        builder.start_lp(2, 3, false, &lp)?;
        builder.add_pk_common(b"alpha", 300, false)?;
        builder.add_pk_common(b"delta", 100, true)?;
        let index = build_tantivy_index(&["alpha", "delta"])?;
        builder.set_tantivy_index(&index)?;
        builder.finish_lp()?;
        Ok(())
    })
    .await?;

    let (_guard2, file2) = build_packed_file(|builder| {
        builder.start_lp(2, 3, false, &lp)?;
        builder.add_pk_common(b"alpha", 250, false)?;
        builder.add_pk_common(b"beta", 200, false)?;
        let index = build_tantivy_index(&["alpha2", "beta"])?;
        builder.set_tantivy_index(&index)?;
        builder.finish_lp()?;
        Ok(())
    })
    .await?;

    let existing = HashSet::new();
    let tracked = tracked(&[(2, 3)]);
    let outputs = merge_fts_l0_l1(&[file1, file2], merge_opt(), 0, &existing, &tracked).await?;
    assert_eq!(outputs.l1_files.len(), 1);
    assert!(outputs.l2_files.is_empty());

    let super::L1FileOutput { data, .. } = &outputs.l1_files[0];
    let (_guard_out, merged) = PackedFile::from_buffer(data.as_ref()).await?;
    let lp = merged.get_logical_partition(&lp).await?.unwrap();

    let lp = lp.as_common_lp().unwrap();
    assert_eq!(lp.props().get_n_pk(), 4);
    assert_eq!(index_doc_count(lp.tantivy_index_data())?, 4);

    let mut iter = lp.pk_iter()?;
    let mut entries = Vec::new();
    while let Some((pk, version, delete_mark)) = iter.next().await? {
        entries.push((pk.to_vec(), version, delete_mark != 0));
    }
    assert_eq!(
        entries,
        vec![
            (b"alpha".to_vec(), 300, false),
            (b"alpha".to_vec(), 250, false),
            (b"beta".to_vec(), 200, false),
            (b"delta".to_vec(), 100, true),
        ]
    );

    assert_eq!(search_doc_ids(lp.tantivy_index_data(), "alpha")?, vec![0]);
    assert_eq!(search_doc_ids(lp.tantivy_index_data(), "alpha2")?, vec![1]);
    assert_eq!(search_doc_ids(lp.tantivy_index_data(), "beta")?, vec![2]);
    assert_eq!(search_doc_ids(lp.tantivy_index_data(), "delta")?, vec![3]);

    Ok(())
}

#[tokio::test]
async fn merge_splits_when_size_limit_reached() -> Result<()> {
    let lp_keys: Vec<_> = (0..4).map(|i| lp_key(5, i)).collect();
    let (_guard, file) = build_packed_file(|builder| {
        for (i, lp) in lp_keys.iter().enumerate() {
            builder.start_lp(5, i as i64, true, lp)?;
            builder.add_pk_int(i as i64, (i as u64) + 1, false)?;
            let index = build_tantivy_index(&["payload"])?;
            builder.set_tantivy_index(&index)?;
            builder.finish_lp()?;
        }
        Ok(())
    })
    .await?;

    let existing = HashSet::new();
    let tracked = tracked(&[(5, 0), (5, 1), (5, 2), (5, 3)]);
    let outputs = merge_fts_l0_l1(
        &[file],
        PackedFileMergeOpt {
            max_pack_file_size: 0,
            ..merge_opt()
        },
        0,
        &existing,
        &tracked,
    )
    .await?;
    assert_eq!(outputs.l1_files.len(), lp_keys.len());

    let mut seen = 0;
    for super::L1FileOutput { data, .. } in &outputs.l1_files {
        let (_guard_out, file) = PackedFile::from_buffer(data.as_ref()).await?;
        let mut iter = file.lp_iter()?;
        if let Some(lp_entry) = iter.next_lp().await? {
            seen += 1;
            assert!(iter.next_lp().await?.is_none());
            match lp_entry {
                EPackedFileLp::Int(_) => {}
                _ => panic!("expected Int LP"),
            }
        } else {
            panic!("output packed file without LPs");
        }
    }
    assert_eq!(seen, lp_keys.len());
    Ok(())
}

#[tokio::test]
async fn merge_errors_on_lp_property_mismatch() -> Result<()> {
    let lp = lp_key(8, 8);

    let (_guard1, file1) = build_packed_file(|builder| {
        builder.start_lp(8, 8, true, &lp)?;
        builder.add_pk_int(1, 100, false)?;
        let index = build_tantivy_index(&["int"])?;
        builder.set_tantivy_index(&index)?;
        builder.finish_lp()?;
        Ok(())
    })
    .await?;

    let (_guard2, file2) = build_packed_file(|builder| {
        builder.start_lp(8, 8, false, &lp)?;
        builder.add_pk_common(b"c", 90, false)?;
        let index = build_tantivy_index(&["common"])?;
        builder.set_tantivy_index(&index)?;
        builder.finish_lp()?;
        Ok(())
    })
    .await?;

    let existing = HashSet::new();
    let tracked = tracked(&[(8, 8)]);
    let err = merge_fts_l0_l1(&[file1, file2], merge_opt(), 0, &existing, &tracked)
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("is_int_handle"),
        "unexpected error message: {:?}",
        err
    );
    Ok(())
}
