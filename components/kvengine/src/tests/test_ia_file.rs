// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::rc::Rc;
use std::sync::Arc;
use futures::executor::block_on;
use test_util::init_log_for_test;
use crate::{dfs, Iterator};
use crate::dfs::FileType;
use crate::ia::ia_file::IaFile;
use crate::ia::manager::{IaManager};
use crate::ia::util::IaManagerOptionsBuilder;
use crate::table::sstable::{BlockCache, SsTable};
use crate::tests::{new_table, new_test_engine_opt};
use crate::util::test_util::KeyBuilder;

#[test]
fn test_sync_read() {
    init_log_for_test();

    let tempdir = tempfile::tempdir().unwrap();
    let local_path = tempdir.path();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .thread_name("test-sync-read")
        .enable_all()
        .worker_threads(4)
        .build()
        .unwrap();

    let file_id = 1;

    let (engine, _) = new_test_engine_opt(true, 1024, "");
    let mut saved_vals: Vec<Rc<Vec<u8>>> = Vec::new();
    let t = new_table(&engine, file_id, 0, 100, 1000, false, &mut saved_vals);

    let ia_rt = tokio::runtime::Builder::new_multi_thread()
        .thread_name("ia-mgr")
        .enable_all()
        .worker_threads(2)
        .build()
        .unwrap();
    let options = IaManagerOptionsBuilder::default().segment_size(4096).build().unwrap();
    let mgr = IaManager::new(
        options,
        engine.fs.clone(),
        None,
        ia_rt.into(),
    ).unwrap();

    let dfs_opts = dfs::Options::default().with_shard(1, 1);
    block_on(IaFile::prepare_table_meta(file_id, FileType::Sst, t.meta_offset() as u64, local_path, &dfs_opts, &mgr)).unwrap();
    let ia_file = IaFile::open_in_path(file_id, FileType::Sst, local_path, mgr.clone()).unwrap();
    let t_async = SsTable::new(Arc::new(ia_file), BlockCache::None, None).unwrap();

    let kb = &engine.key_builder;
    verify_table_by_scan(&kb, &t, 0, 100, 1000);
    verify_table_by_scan(&kb, &t_async, 0, 100, 1000);

    let kb = kb.clone();
    let task = runtime.spawn(async move {
        verify_table_by_scan(&kb, &t_async, 0, 100, 1000);
    });
    block_on(task).unwrap();
}

#[track_caller]
fn verify_table_by_scan(kb: &KeyBuilder, t: &SsTable, begin: usize, end: usize, ver: u64) {
    let mut i = begin;
    let mut it = t.new_iterator(false, false);
    it.rewind();
    while it.valid() {
        let key = it.key();
        assert_eq!(kb.i_to_inner_key(i).as_ref(), key);
        let val = it.value();
        assert_eq!(val.version, ver);
        assert_eq!(val.get_value(), key.repeat(2));

        it.next();
        i += 1;
    }
    assert_eq!(i, end);
}
