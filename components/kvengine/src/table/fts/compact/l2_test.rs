// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use anyhow::Result;

use super::merge_fts_l2_files;
use crate::table::fts::{dedicated_file::DedicatedFileBuilderOptions, lp_key, test_util::new_ded};

#[tokio::test]
async fn merge_l2_dedicated_files_int_pk() -> Result<()> {
    let file1 = new_ded(1)
        .lp(100, 0, |d| {
            d(1, 100, false, "doc1");
            d(2, 90, false, "doc2");
        })
        .finish_as_file();

    let file2 = new_ded(2)
        .lp(100, 0, |d| {
            d(1, 110, false, "doc3");
            d(3, 80, true, "doc4");
        })
        .finish_as_file();

    let files = vec![file1, file2];

    let output = merge_fts_l2_files(&files, 0, DedicatedFileBuilderOptions::default())
        .await?
        .expect("should produce merged file");
    assert_eq!(output.summary.props.get_table_id(), 100);
    assert_eq!(output.summary.props.get_pk_total(), 4);
    assert_eq!(output.summary.props.get_lp_key(), lp_key(100, 0));
    Ok(())
}
