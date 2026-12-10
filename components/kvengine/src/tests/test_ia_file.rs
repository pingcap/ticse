// Copyright 2025 PingCAP, Inc.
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

use std::{rc::Rc, sync::Arc, time::Duration};

use futures::executor::block_on;
use test_util::init_log_for_test;
use tikv_util::deadline::Deadline;
use tracker::{
    GLOBAL_TRACKERS, RequestInfo, RequestType, clear_tls_tracker_token, set_tls_tracker_token,
};

use crate::{
    Iterator,
    ia::{ia_file::IaFile, manager::IaManager, util::IaManagerOptionsBuilder},
    table::{
        file::{File, InMemFile},
        sstable::{BlockCache, Footer, NewSsTableCtx, SsTable},
        tiny_meta::SstTinyMeta,
    },
    tests::{ReadMode, new_table, new_test_engine_opt},
    util::test_util::KeyBuilder,
};

#[rstest::rstest]
#[case::concurrency(2)]
#[case::concurrency(8)]
fn test_cold_ia_scan_requires_async_fill(#[case] concurrency: usize) {
    init_log_for_test();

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
    let sync_read_concurrency = concurrency.div_ceil(2);
    let options = IaManagerOptionsBuilder::default()
        .segment_size(4096)
        .sync_read(false, sync_read_concurrency, Duration::from_secs(3))
        .build()
        .unwrap();
    let mgr = IaManager::new(options, engine.fs.clone(), None, ia_rt.into()).unwrap();
    let t_async = convert_local_sst_to_ia(&t, mgr.clone());

    // Even with synchronous IA reads enabled on the file, navigation and point
    // reads return the miss to the caller.
    let mut cold_iter = t_async.new_iterator(false, false);
    assert!(matches!(
        cold_iter.rewind(),
        Err(crate::table::Error::NotReady(_))
    ));
    let key = engine.key_builder.i_to_inner_key(0);
    let key_hash = farmhash::fingerprint64(&key.as_ref());
    assert!(matches!(
        t_async.get(key.as_ref(), 1000, key_hash, &mut vec![], 1),
        Err(crate::table::Error::NotReady(_))
    ));

    // Concurrent scans fill cold ranges through the async entry point.
    let unified_pool = tokio::runtime::Builder::new_multi_thread()
        .thread_name("sync-read-unified-pool")
        .enable_all()
        .worker_threads(concurrency)
        .build()
        .unwrap();
    let mut js = tokio::task::JoinSet::new();
    for i in 0..concurrency {
        let kb = engine.key_builder.clone();
        let tt = if i & 1 == 0 {
            t_async.clone()
        } else {
            t.clone()
        };
        let task = unified_pool.spawn(async move {
            verify_table_by_scan(&kb, &tt, 0, 100, 1000, ReadMode::Async).await;
        });
        js.spawn_on(task, unified_pool.handle());
    }
    block_on(async move {
        while let Some(r) = js.join_next().await {
            r.unwrap().unwrap();
        }
    });
    // A synchronous scan can now use the resident segments.
    block_on(verify_table_by_scan(
        &engine.key_builder,
        &t_async,
        0,
        100,
        1000,
        ReadMode::Sync,
    ));
}

pub(crate) async fn verify_table_by_scan(
    kb: &KeyBuilder,
    t: &SsTable,
    begin: usize,
    end: usize,
    ver: u64,
    mode: ReadMode,
) {
    let mut i = begin;
    let mut it = t.new_iterator(false, false);
    mode.read(|| it.rewind()).await.unwrap();
    while it.valid() {
        let key = it.key();
        assert_eq!(kb.i_to_inner_key(i).as_ref(), key);
        let val = it.value();
        assert_eq!(val.version, ver);
        assert_eq!(val.get_value(), key.repeat(2));

        mode.read(|| it.next()).await.unwrap();
        i += 1;
    }
    assert_eq!(i, end);
}

// The current SST block holds an inline value. Its history block references a
// blob stored in IA.
fn ia_history_blob_fixture(
    ia_sst: bool,
) -> (crate::test_engine::TestEngine, crate::read::Iterator) {
    let engine = ia_history_fixture(ia_sst);
    let snap = engine.get_shard(1).unwrap().new_snap_access();
    let iter = block_on(snap.new_iterator_async(crate::WRITE_CF, false, true, None, false));
    (engine, iter)
}

// Key 1 has a cold blob at version 10 and an inline value at 20.
fn ia_history_fixture(ia_sst: bool) -> crate::test_engine::TestEngine {
    use crate::{
        EXTRA_CF, FileMeta, LOCK_CF, ShardCf, ShardCfBuilder, ShardDataBuilder, WRITE_CF,
        dfs::FileType,
        table::{
            ChecksumType, NO_COMPRESSION, Value,
            blobtable::{blobtable::BlobTable, builder::BlobTableBuilder},
            sstable::Builder,
        },
    };
    let (engine, _apply) = new_test_engine_opt(true, 256, "");
    let manager = engine.new_ia_manager(
        IaManagerOptionsBuilder::default()
            .dfs_concurrency(1, 1)
            .build()
            .unwrap(),
    );
    let key = engine.key_builder().i_to_inner_key(1);
    let mut blob = BlobTableBuilder::new(102, NO_COMPRESSION, 0, 0, 1024, None);
    let reference = blob.add_blob(key.as_ref(), 10, b"history", None).unwrap();
    let blob_bytes = blob.finish();
    let blob_meta = blob_bytes.slice(blob.meta_offset()..);
    super::dfs_create_table(
        engine.fs.as_ref(),
        102,
        blob_bytes,
        crate::dfs::Options::default().with_type(FileType::Blob),
    )
    .unwrap();
    let ia_blob = IaFile::open(
        102,
        &FileMeta {
            file_type: FileType::Blob,
            ..Default::default()
        },
        Arc::new(InMemFile::new(102, blob_meta)),
        manager.clone(),
        true,
        0,
    )
    .unwrap();
    let blob_table = BlobTable::new(Arc::new(ia_blob)).unwrap();

    let mut builder = Builder::new(101, 256, NO_COMPRESSION, 0, ChecksumType::Crc32, None);
    builder
        .add(
            key.as_ref(),
            &Value::new_with_meta_version(0, 20, 0, b"current"),
            None,
        )
        .unwrap();
    let mut old = Value::new_with_meta_version(0, 10, 0, b"");
    old.set_blob_ref();
    builder.add(key.as_ref(), &old, Some(reference)).unwrap();
    let mut bytes = Vec::new();
    builder.finish(0, &mut bytes).unwrap();
    let bytes = bytes::Bytes::from(bytes);
    super::dfs_create_table(engine.fs.as_ref(), 101, bytes.clone(), Default::default()).unwrap();
    let local = SsTable::new(
        Arc::new(InMemFile::new(101, bytes)),
        BlockCache::None,
        cloud_encryption::EncryptionState::Disabled,
    )
    .unwrap();
    let mut cf = ShardCfBuilder::new(WRITE_CF);
    let table = if ia_sst {
        convert_local_sst_to_ia(&local, manager.clone())
    } else {
        local
    };
    cf.add_table(table, 1);
    let shard = engine.get_shard(1).unwrap();
    let mut data = ShardDataBuilder::new(shard.get_data());
    data.set_cfs([cf.build(), ShardCf::new(LOCK_CF), ShardCf::new(EXTRA_CF)]);
    data.set_blob_tbls(std::collections::HashMap::from([(102, blob_table)]).into());
    shard.set_data(data.build());
    engine
}

#[test]
#[should_panic(expected = "failed to load block:")]
fn test_row_iterator_missing_ia_sst_panics_on_current_block_fill() {
    let (engine, mut iter) = ia_history_blob_fixture(true);
    block_on(engine.fs.permanently_remove(101, Default::default())).unwrap();
    let _ = block_on(iter.rewind_async());
}

#[test]
#[should_panic(expected = "failed to seek old-version block:")]
fn test_row_iterator_missing_ia_sst_panics_on_history_block_fill() {
    let (engine, mut iter) = ia_history_blob_fixture(true);
    block_on(iter.rewind_async()).unwrap();
    assert_eq!(iter.val().unwrap(), b"current");
    block_on(engine.fs.permanently_remove(101, Default::default())).unwrap();
    let _ = block_on(iter.next_async());
}

pub(crate) fn open_ia_file_from_sst(t: &SsTable, mgr: IaManager) -> IaFile {
    let meta_data = t
        .file()
        .read(
            t.meta_offset() as u64,
            t.size() as usize - t.meta_offset() as usize,
        )
        .unwrap();
    let meta_file = InMemFile::new(t.id(), meta_data);
    IaFile::open_for_sst(t.id(), Arc::new(meta_file), mgr, None, true, 0).unwrap()
}

pub(crate) fn convert_local_sst_to_ia(t: &SsTable, mgr: IaManager) -> SsTable {
    let ia_file = open_ia_file_from_sst(t, mgr);
    SsTable::new(
        Arc::new(ia_file),
        BlockCache::None,
        cloud_encryption::EncryptionState::Disabled,
    )
    .unwrap()
}

#[test]
fn test_open_for_sst_with_tiny_meta_matches() {
    init_log_for_test();

    let file_id = 1;
    let (engine, _) = new_test_engine_opt(true, 256, "");
    let mut saved_vals: Vec<Rc<Vec<u8>>> = Vec::new();
    let t = new_table(&engine, file_id, 0, 100, 1000, false, &mut saved_vals);

    let ia_rt = tokio::runtime::Builder::new_multi_thread()
        .thread_name("ia-mgr")
        .enable_all()
        .worker_threads(1)
        .build()
        .unwrap();
    let options = IaManagerOptionsBuilder::default()
        .segment_size(512)
        .build()
        .unwrap();
    let mgr = IaManager::new(options, engine.fs.clone(), None, ia_rt.into()).unwrap();

    let ia_file = Arc::new(open_ia_file_from_sst(&t, mgr.clone()));
    let meta_file = ia_file.table_meta_file().clone();

    let mut ctx = NewSsTableCtx::default();
    let ia_table = SsTable::new_with_ctx(
        ia_file.clone(),
        BlockCache::None,
        cloud_encryption::EncryptionState::Disabled,
        &mut ctx,
    )
    .unwrap();

    let (footer, props_data) = ctx
        .footer_and_properties_data
        .expect("footer and props data");
    let sst_tiny_meta = SstTinyMeta::from_sstable(&ia_table, footer, props_data.as_ref());
    let segment_offsets = sst_tiny_meta
        .segment_offsets
        .as_ref()
        .expect("segment offsets should be present");
    assert!(!segment_offsets.is_empty());
    let ia_with_tiny =
        IaFile::open_for_sst(t.id(), meta_file, mgr, Some(&sst_tiny_meta), true, 0).unwrap();

    assert_eq!(ia_file.id, ia_with_tiny.id);
    assert_eq!(ia_file.size, ia_with_tiny.size);
    assert_eq!(ia_file.ftype, ia_with_tiny.ftype);
    assert_eq!(ia_file.table_meta_off, ia_with_tiny.table_meta_off);
    let segment_offsets_u64: Vec<u64> = segment_offsets.iter().copied().map(u64::from).collect();
    assert_eq!(ia_file.segment_offsets, segment_offsets_u64);
    assert_eq!(ia_file.segment_offsets, ia_with_tiny.segment_offsets);
}

#[test]
fn test_open_for_sst_rejects_footer_outside_table() {
    init_log_for_test();

    let file_id = 1;
    let (engine, _) = new_test_engine_opt(true, 256, "");
    let mut saved_vals: Vec<Rc<Vec<u8>>> = Vec::new();
    let table = new_table(&engine, file_id, 0, 100, 1000, false, &mut saved_vals);
    let manager = engine.new_ia_manager(IaManagerOptionsBuilder::default().build().unwrap());

    let mut meta_data = table
        .file()
        .read(
            table.meta_offset() as u64,
            table.size() as usize - table.meta_offset() as usize,
        )
        .unwrap()
        .to_vec();
    let footer_offset = meta_data.len() - SsTable::footer_size();
    let mut footer = Footer::default();
    footer.unmarshal(&meta_data[footer_offset..]);
    let table_size = footer.meta_offset() as usize + meta_data.len();
    // Keep the offsets ordered but move properties one byte into the footer.
    footer.properties_offset = (table_size - SsTable::footer_size() + 1) as u32;
    let mut footer_data = Vec::with_capacity(SsTable::footer_size());
    footer.marshal(&mut footer_data);
    meta_data[footer_offset..].copy_from_slice(&footer_data);

    let meta_file = Arc::new(InMemFile::new(file_id, meta_data.into()));
    assert!(matches!(
        IaFile::open_for_sst(file_id, meta_file, manager, None, true, 0),
        Err(crate::table::Error::InvalidFileSize)
    ));
}

#[test]
fn test_ia_remote_read_stats_follow_cache_state() {
    init_log_for_test();

    let file_id = 1;
    let (engine, _) = new_test_engine_opt(true, 256, "");
    let mut saved_vals: Vec<Rc<Vec<u8>>> = Vec::new();
    let t = new_table(&engine, file_id, 0, 8, 1000, false, &mut saved_vals);

    let ia_rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let options = IaManagerOptionsBuilder::default()
        .segment_size(4096)
        .build()
        .unwrap();
    let mgr = IaManager::new(options, engine.fs.clone(), None, ia_rt.into()).unwrap();
    let ia_file = open_ia_file_from_sst(&t, mgr);
    let expected_segment_bytes = ia_file.get_segment_ident(0).unwrap().size();

    let token = GLOBAL_TRACKERS.insert(tracker::Tracker::new(RequestInfo {
        region_id: 1,
        start_ts: 0,
        task_id: 1,
        resource_group_tag: vec![],
        request_type: RequestType::CoprocessorDag,
        is_remote: false,
        remote_decision_reason: "",
    }));
    set_tls_tracker_token(token);
    let first_read = ia_file.read_async(0, 16);
    let first_data = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(first_read)
        .unwrap();
    assert_eq!(first_data.len(), 16);
    let first_metrics = GLOBAL_TRACKERS
        .with_tracker(token, |tracker| tracker.metrics.clone())
        .unwrap();
    clear_tls_tracker_token();
    GLOBAL_TRACKERS.remove(token);

    assert_eq!(first_metrics.ia_remote_read_segment_count, 1);
    assert_eq!(
        first_metrics.ia_remote_read_segment_bytes,
        expected_segment_bytes
    );
    assert_eq!(first_metrics.ia_cache_hit_count, 0);

    let token = GLOBAL_TRACKERS.insert(tracker::Tracker::new(RequestInfo {
        region_id: 1,
        start_ts: 0,
        task_id: 2,
        resource_group_tag: vec![],
        request_type: RequestType::CoprocessorDag,
        is_remote: false,
        remote_decision_reason: "",
    }));
    set_tls_tracker_token(token);
    let second_read = ia_file.read_async(0, 16);
    let second_data = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(second_read)
        .unwrap();
    assert_eq!(second_data.len(), 16);
    let second_metrics = GLOBAL_TRACKERS
        .with_tracker(token, |tracker| tracker.metrics.clone())
        .unwrap();
    clear_tls_tracker_token();
    GLOBAL_TRACKERS.remove(token);

    assert_eq!(second_metrics.ia_remote_read_segment_count, 0);
    assert_eq!(second_metrics.ia_remote_read_segment_bytes, 0);
    assert_eq!(second_metrics.ia_remote_read_segment_nanos, 0);
    assert_eq!(second_metrics.ia_cache_hit_count, 1);
}

#[test]
fn test_ia_mmap_range_remote_read_stats_follow_cache_state() {
    init_log_for_test();

    let file_id = 1;
    let (engine, _) = new_test_engine_opt(true, 256, "");
    let mut saved_vals: Vec<Rc<Vec<u8>>> = Vec::new();
    let t = new_table(&engine, file_id, 0, 8, 1000, false, &mut saved_vals);

    let ia_rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let options = IaManagerOptionsBuilder::default()
        .segment_size(4096)
        .build()
        .unwrap();
    let mgr = IaManager::new(options, engine.fs.clone(), None, ia_rt.into()).unwrap();
    let ia_file = open_ia_file_from_sst(&t, mgr);
    let expected_segment_bytes = ia_file.get_segment_ident(0).unwrap().size();

    let token = GLOBAL_TRACKERS.insert(tracker::Tracker::new(RequestInfo {
        region_id: 1,
        start_ts: 0,
        task_id: 1,
        resource_group_tag: vec![],
        request_type: RequestType::CoprocessorDag,
        is_remote: false,
        remote_decision_reason: "",
    }));
    set_tls_tracker_token(token);
    let first_read = ia_file.mmap_range(0, 16);
    let (first_data, _) = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(first_read)
        .unwrap();
    assert_eq!(first_data.len(), 16);
    let first_metrics = GLOBAL_TRACKERS
        .with_tracker(token, |tracker| tracker.metrics.clone())
        .unwrap();
    clear_tls_tracker_token();
    GLOBAL_TRACKERS.remove(token);

    assert_eq!(first_metrics.ia_remote_read_segment_count, 1);
    assert_eq!(
        first_metrics.ia_remote_read_segment_bytes,
        expected_segment_bytes
    );
    assert_eq!(first_metrics.ia_cache_hit_count, 0);

    let token = GLOBAL_TRACKERS.insert(tracker::Tracker::new(RequestInfo {
        region_id: 1,
        start_ts: 0,
        task_id: 2,
        resource_group_tag: vec![],
        request_type: RequestType::CoprocessorDag,
        is_remote: false,
        remote_decision_reason: "",
    }));
    set_tls_tracker_token(token);
    let second_read = ia_file.mmap_range(0, 16);
    let (second_data, _) = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(second_read)
        .unwrap();
    assert_eq!(second_data.len(), 16);
    let second_metrics = GLOBAL_TRACKERS
        .with_tracker(token, |tracker| tracker.metrics.clone())
        .unwrap();
    clear_tls_tracker_token();
    GLOBAL_TRACKERS.remove(token);

    assert_eq!(second_metrics.ia_remote_read_segment_count, 0);
    assert_eq!(second_metrics.ia_remote_read_segment_bytes, 0);
    assert_eq!(second_metrics.ia_remote_read_segment_nanos, 0);
    assert_eq!(second_metrics.ia_cache_hit_count, 1);
}

#[test]
fn test_ia_prefetch_and_read_record_remote_miss_once_and_executor_hit() {
    init_log_for_test();

    let file_id = 1;
    let (engine, _) = new_test_engine_opt(true, 256, "");
    let mut saved_vals: Vec<Rc<Vec<u8>>> = Vec::new();
    let t = new_table(&engine, file_id, 0, 8, 1000, false, &mut saved_vals);

    let ia_rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let options = IaManagerOptionsBuilder::default()
        .segment_size(4096)
        .build()
        .unwrap();
    let mgr = IaManager::new(options, engine.fs.clone(), None, ia_rt.into()).unwrap();
    let ia_file = open_ia_file_from_sst(&t, mgr);
    let ident = ia_file.get_segment_ident(0).unwrap();
    let expected_segment_bytes = ident.size();

    let token = GLOBAL_TRACKERS.insert(tracker::Tracker::new(RequestInfo {
        region_id: 1,
        start_ts: 0,
        task_id: 1,
        resource_group_tag: vec![],
        request_type: RequestType::CoprocessorDag,
        is_remote: false,
        remote_decision_reason: "",
    }));
    set_tls_tracker_token(token);
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            ia_file
                .mgr
                .prefetch_segment(
                    ident,
                    ia_file.ftype,
                    0,
                    Deadline::from_now(Duration::from_secs(3)),
                    None,
                    true,
                    None,
                )
                .await
                .unwrap();
            let data = ia_file.read_async(0, 16).await.unwrap();
            assert_eq!(data.len(), 16);
        });
    let metrics = GLOBAL_TRACKERS
        .with_tracker(token, |tracker| tracker.metrics.clone())
        .unwrap();
    clear_tls_tracker_token();
    GLOBAL_TRACKERS.remove(token);

    assert_eq!(metrics.ia_remote_read_segment_count, 1);
    assert_eq!(metrics.ia_remote_read_segment_bytes, expected_segment_bytes);
    assert_eq!(metrics.ia_cache_hit_count, 1);
}
