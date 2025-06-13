// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{path::Path, rc::Rc, sync::Arc, time::Duration};

use futures::executor::block_on;
use schema::schema::{StorageClass, StorageClassSpec, StorageClassTransitRule};
use test_util::init_log_for_test;
use txn_types::TimeStamp;

use crate::{
    dfs,
    dfs::FileType,
    ia::{
        ia_auto_file::{IaAutoFile, TransitResult},
        ia_file::IaFile,
        manager::IaManager,
        util::IaManagerOptionsBuilder,
    },
    table::sstable::{BlockCache, SsTable},
    tests::{
        new_table, new_test_engine_opt,
        test_ia_file::{verify_table_by_scan, verify_table_by_scan_async},
    },
    FileMeta,
};

#[test]
fn test_ia_auto_file() {
    init_log_for_test();

    let tempdir = tempfile::tempdir().unwrap();
    let local_path = tempdir.path();
    let file_id = 1;

    let (engine, _) = new_test_engine_opt(true, 1024, "");
    let mut saved_vals: Vec<Rc<Vec<u8>>> = Vec::new();
    let t = new_table(&engine, file_id, 0, 100, 1000, false, &mut saved_vals);
    let local_file = t.file().clone();
    let mgr = engine.new_ia_manager(
        IaManagerOptionsBuilder::default()
            .segment_size(4096)
            .disable_sync_read()
            .build()
            .unwrap(),
    );

    // Open IaAutoFile & SsTable.
    let sc_spec = StorageClassSpec {
        default_tier: StorageClass::Unspecified,
        transit_rules: vec![
            StorageClassTransitRule {
                tier: StorageClass::Ia,
                transit_after: Duration::from_secs(3),
            },
            StorageClassTransitRule {
                tier: StorageClass::Unspecified,
                transit_after: Duration::from_secs(6),
            },
        ],
    };
    let ts10 = TimeStamp::compose(10 * 1000, 0);
    let sst_auto =
        convert_local_sst_to_auto(&t, sc_spec, Some(ts10.into_inner()), &mgr, local_path);
    verify_table_by_scan(&engine.key_builder, &sst_auto, 0, 100, 1000);

    // Downcast.
    let ia_auto_f = sst_auto
        .file()
        .clone()
        .as_any()
        .downcast::<IaAutoFile>()
        .unwrap();

    // Transit.
    let ts12 = TimeStamp::compose(12 * 1000, 0);
    let res = ia_auto_f.try_transit(Some(ts12.into_inner()), None, &engine);
    assert_eq!(res, TransitResult::NoNeed);

    let ts13 = TimeStamp::compose(13 * 1000, 0);
    let res = ia_auto_f.try_transit(Some(ts13.into_inner()), None, &engine);
    assert_eq!(res, TransitResult::TransitedToIa);
    // verify_table_by_scan() will panic for "IaMgr(sync read disabled)".
    block_on(verify_table_by_scan_async(
        &engine.key_builder,
        &sst_auto,
        0,
        100,
        1000,
    ));

    let ts16 = TimeStamp::compose(16 * 1000, 0);
    let res = ia_auto_f.try_transit(Some(ts16.into_inner()), None, &engine);
    assert_eq!(res, TransitResult::RequireLocalFile);

    let res = ia_auto_f.try_transit(Some(ts16.into_inner()), Some(local_file), &engine);
    assert_eq!(res, TransitResult::TransitedToLocal);
    verify_table_by_scan(&engine.key_builder, &sst_auto, 0, 100, 1000);
}

pub(crate) fn convert_local_sst_to_auto(
    t: &SsTable,
    sc_spec: StorageClassSpec,
    max_ts: Option<u64>,
    mgr: &IaManager,
    local_path: &Path,
) -> SsTable {
    let dfs_opts = dfs::Options::default().with_shard(1, 1);
    block_on(IaFile::prepare_table_meta(
        t.id(),
        FileType::Sst,
        t.meta_offset() as u64,
        local_path,
        &dfs_opts,
        &mgr,
    ))
    .unwrap();
    let fm = FileMeta {
        file_type: FileType::Sst,
        ..Default::default()
    };
    let ia_file = IaFile::open_in_path(t.id(), &fm, local_path, mgr.clone()).unwrap();
    let ia_auto_file = IaAutoFile::new(
        ia_file,
        Some(t.file().clone()),
        max_ts.unwrap_or(t.max_ts),
        sc_spec,
    );
    SsTable::new(Arc::new(ia_auto_file), BlockCache::None, None).unwrap()
}
