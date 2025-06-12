// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{rc::Rc, sync::Arc, time::Duration};

use bytes::Bytes;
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

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .thread_name("ia-mgr")
        .enable_all()
        .worker_threads(2)
        .build()
        .unwrap();
    let options = IaManagerOptionsBuilder::default()
        .segment_size(4096)
        .disable_sync_read()
        .build()
        .unwrap();
    let mgr = IaManager::new(options, engine.fs.clone(), None, runtime.into()).unwrap();

    let dfs_opts = dfs::Options::default().with_shard(1, 1);
    block_on(IaFile::prepare_table_meta(
        file_id,
        FileType::Sst,
        t.meta_offset() as u64,
        local_path,
        &dfs_opts,
        &mgr,
    ))
    .unwrap();
    let fm = FileMeta {
        cf: 0,
        level: 0,
        file_type: FileType::Sst,
        smallest: Bytes::new(),
        biggest: Bytes::new(),
        l0_size: 0,
        table_meta_off: 0,
    };
    let ia_file = IaFile::open_in_path(file_id, &fm, local_path, mgr.clone()).unwrap();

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
    let ia_auto_file = Arc::new(IaAutoFile::new(
        ia_file,
        Some(local_file.clone()),
        ts10.into_inner(),
        sc_spec,
    ));
    let sst_auto = SsTable::new(ia_auto_file.clone(), BlockCache::None, None).unwrap();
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
