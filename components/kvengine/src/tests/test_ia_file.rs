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

#[rstest::rstest]
#[case::forward(false)]
#[case::reverse(true)]
fn test_row_iterator_resumes_across_cold_ia_blocks(
    #[case] reversed: bool,
    #[values(false, true)] all_versions: bool,
) {
    use futures::FutureExt;

    use crate::{
        EXTRA_CF, LOCK_CF, ShardCf, ShardCfBuilder, ShardDataBuilder, WRITE_CF,
        table::{ChecksumType, NO_COMPRESSION, Value, sstable::Builder},
    };

    let (engine, _apply) = new_test_engine_opt(true, 256, "");
    let manager = engine.new_ia_manager(
        IaManagerOptionsBuilder::default()
            .segment_size(512)
            .dfs_concurrency(1, 1)
            .sync_read(true, 1, Duration::from_secs(1))
            .build()
            .unwrap(),
    );
    let kb = engine.key_builder();
    let mut cf = ShardCfBuilder::new(WRITE_CF);
    // Put a local table between two IA tables. A local-to-IA transition in
    // either direction must be allowed to suspend on the next table's rewind.
    for (id, keys, cold, level) in [
        (101, 0..8, true, 1),
        (102, 8..16, false, 1),
        (103, 16..24, true, 1),
        (104, 0..24, true, 2),
    ] {
        let mut builder = Builder::new(id, 256, NO_COMPRESSION, 0, ChecksumType::Crc32, None);
        for i in keys {
            let key = kb.i_to_inner_key(i);
            // Interleave versions from two merge children. A history tombstone
            // ends this key's visible version stream.
            let versions: &[u64] = if level == 1 { &[30, 20, 10] } else { &[25, 15] };
            for &version in versions {
                let bytes = [version as u8; 180];
                let meta = if (version == 15 && i % 5 == 0) || (version == 25 && i == 11) {
                    crate::table::BIT_DELETE
                } else {
                    0
                };
                // One key exhausts its entire history above the read timestamp.
                let ts = if i == 13 { version + 40 } else { version };
                let val = Value::new_with_meta_version(meta, ts, 0, &bytes);
                builder.add(key.as_ref(), &val, None).unwrap();
            }
        }
        let mut bytes = Vec::new();
        builder.finish(0, &mut bytes).unwrap();
        let bytes = bytes::Bytes::from(bytes);
        super::dfs_create_table(engine.fs.as_ref(), id, bytes.clone(), Default::default()).unwrap();
        let local = SsTable::new(
            Arc::new(InMemFile::new(id, bytes)),
            BlockCache::None,
            cloud_encryption::EncryptionState::Disabled,
        )
        .unwrap();
        cf.add_table(
            if cold {
                convert_local_sst_to_ia(&local, manager.clone())
            } else {
                local
            },
            level,
        );
    }
    let shard = engine.get_shard(1).unwrap();
    let mut data = ShardDataBuilder::new(shard.get_data());
    data.set_cfs([cf.build(), ShardCf::new(LOCK_CF), ShardCf::new(EXTRA_CF)]);
    shard.set_data(data.build());
    let snap = shard.new_snap_access();

    // A current-thread runtime also rejects the legacy blocking IA fallback.
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let mut iter = snap.new_iterator(WRITE_CF, reversed, all_versions, Some(25), false);
            iter.set_range_async(kb.i_to_outer_key(2).into(), kb.i_to_outer_key(22).into())
                .await
                .unwrap();
            let mut keys: Vec<_> = (2..22).collect();
            if reversed {
                keys.reverse();
            }
            let mut saw_pending_fill = false;
            for key in keys.into_iter().filter(|&key| key != 11 && key != 13) {
                let versions: &[u64] = if !all_versions {
                    &[25]
                } else if key % 5 == 0 {
                    &[25, 20]
                } else {
                    &[25, 20, 15, 10]
                };
                for &version in versions {
                    assert!(iter.valid());
                    assert_eq!(iter.key(), kb.i_to_outer_key(key));
                    assert_eq!(iter.version(), version);
                    assert_eq!(iter.val().unwrap(), &[version as u8; 180]);
                    if saw_pending_fill {
                        iter.next_async().await.unwrap();
                    } else {
                        // Hold the sole download permit. A cold next must yield
                        // the calling thread and resume after the permit returns.
                        let permit = manager.acquire_concurrency_permit(None).await;
                        let mut next = std::pin::pin!(iter.next_async());
                        let first = futures::poll!(next.as_mut());
                        drop(permit);
                        match first {
                            std::task::Poll::Ready(result) => result.unwrap(),
                            std::task::Poll::Pending => {
                                saw_pending_fill = true;
                                next.await.unwrap();
                            }
                        }
                    }
                }
            }
            assert!(saw_pending_fill);
            assert!(!iter.valid());
            assert!(iter.take_skipped_tombstones() > 0);
            // Revisit the same range with the IA cache populated.
            let permit = manager.acquire_concurrency_permit(None).await;
            iter.seek_async(&kb.i_to_outer_key(4))
                .now_or_never()
                .unwrap()
                .unwrap();
            assert_eq!(
                (iter.key(), iter.version()),
                (kb.i_to_outer_key(4).as_slice(), 25)
            );
            iter.next_async().now_or_never().unwrap().unwrap();
            if all_versions {
                assert_eq!(iter.version(), 20);
            } else {
                let next_key = if reversed { 3 } else { 5 };
                assert_eq!(iter.key(), kb.i_to_outer_key(next_key));
                assert_eq!(iter.version(), 25);
            }
            // A synchronous seek over warm segments must also succeed while cold
            // sync IO is forbidden on the current-thread runtime.
            iter.seek(&kb.i_to_outer_key(18)).unwrap();
            assert_eq!(iter.key(), kb.i_to_outer_key(18));
            assert_eq!(iter.version(), 25);
            drop(permit);
            iter.rewind_async().await.unwrap();
            assert_eq!(iter.key(), kb.i_to_outer_key(if reversed { 21 } else { 2 }));
        });
}

// The current SST block holds an inline value. Its history block references a
// blob stored in IA.
fn ia_history_blob_fixture(
    ia_sst: bool,
) -> (crate::test_engine::TestEngine, crate::read::Iterator) {
    let engine = ia_history_fixture(ia_sst);
    let snap = engine.get_shard(1).unwrap().new_snap_access();
    let iter = snap.new_iterator(crate::WRITE_CF, false, true, None, false);
    (engine, iter)
}

// Key 1 has a cold blob at version 10 and an inline value at 20.
fn ia_history_fixture(ia_sst: bool) -> crate::test_engine::TestEngine {
    ia_point_read_fixture(ia_sst, true).0
}

// Key 1 has a cold blob at version 10 and optionally an inline value at 20.
fn ia_point_read_fixture(
    ia_sst: bool,
    inline_latest: bool,
) -> (crate::test_engine::TestEngine, IaManager) {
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
    if inline_latest {
        builder
            .add(
                key.as_ref(),
                &Value::new_with_meta_version(0, 20, 0, b"current"),
                None,
            )
            .unwrap();
    }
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
    (engine, manager)
}

#[test]
fn test_prefix_probe_returns_not_ready_until_cold_sst_is_filled() {
    let (engine, _) = ia_point_read_fixture(true, true);
    let snap = engine.get_shard(1).unwrap().new_snap_access();
    let key = engine.key_builder().i_to_outer_key(1);
    assert!(matches!(
        snap.has_data_in_prefix(&key),
        Err(crate::table::Error::NotReady(_))
    ));
    assert!(block_on(snap.has_data_in_prefix_async(&key)).unwrap());
    assert!(snap.has_data_in_prefix(&key).unwrap());
    assert!(
        !block_on(snap.has_data_in_prefix_async(&engine.key_builder().i_to_outer_key(2))).unwrap()
    );
}

#[test]
fn test_point_reads_fill_cold_sst_and_history() {
    use crate::{WRITE_CF, table::Error::NotReady};

    let (engine, _) = ia_point_read_fixture(true, true);
    let snap = engine.get_shard(1).unwrap().new_snap_access();
    let key = engine.key_builder().i_to_outer_key(1);
    assert!(matches!(snap.get(WRITE_CF, &key, 10), Err(NotReady(_))));
    assert!(matches!(
        snap.get_newer(WRITE_CF, &key, 10),
        Err(NotReady(_))
    ));
    assert!(matches!(
        snap.has_newer(WRITE_CF, &key, 10),
        Err(NotReady(_))
    ));
    assert!(block_on(snap.has_newer_async(WRITE_CF, &key, 10)).unwrap());
    assert!(!block_on(snap.has_newer_async(WRITE_CF, &key, 20)).unwrap());

    let latest = block_on(snap.get_async(WRITE_CF, &key, 0)).unwrap();
    assert_eq!(
        (latest.version, latest.get_value()),
        (20, b"current".as_slice())
    );
    let history = block_on(snap.get_async(WRITE_CF, &key, 10)).unwrap();
    assert_eq!(
        (history.version, history.get_value()),
        (10, b"history".as_slice())
    );
    assert!(
        !block_on(snap.get_async(WRITE_CF, &key, 9))
            .unwrap()
            .is_valid()
    );
}

#[test]
fn test_point_reads_propagate_blob_fill_errors_but_has_newer_skips_blobs() {
    use crate::{WRITE_CF, table::Error};

    let (engine, _) = ia_point_read_fixture(true, false);
    block_on(engine.fs.permanently_remove(
        102,
        crate::dfs::Options::default().with_type(crate::dfs::FileType::Blob),
    ))
    .unwrap();
    let snap = engine.get_shard(1).unwrap().new_snap_access();
    let key = engine.key_builder().i_to_outer_key(1);
    assert!(block_on(snap.has_newer_async(WRITE_CF, &key, 9)).unwrap());
    assert!(matches!(
        block_on(snap.get_async(WRITE_CF, &key, 10)),
        Err(Error::Io(_))
    ));
    assert!(matches!(
        block_on(snap.get_newer_async(WRITE_CF, &key, 9)),
        Err(Error::Io(_))
    ));
}

#[rstest::rstest]
#[case::get(false)]
#[case::get_newer(true)]
fn test_point_read_rechecks_memtable_after_blob_fill(#[case] newer: bool) {
    use crate::{WRITE_CF, table::Error::NotReady};

    let (engine, manager) = ia_point_read_fixture(false, false);
    let shard = engine.get_shard(1).unwrap();
    let snap = shard.new_snap_access();
    let key = engine.key_builder().i_to_outer_key(1);
    assert!(snap.has_newer(WRITE_CF, &key, 9).unwrap());
    assert!(matches!(snap.get(WRITE_CF, &key, 0), Err(NotReady(_))));
    assert!(matches!(
        snap.get_newer(WRITE_CF, &key, 9),
        Err(NotReady(_))
    ));

    block_on(async {
        // The SST is local. Hold the only download permit so the lookup
        // suspends after selecting the blob reference.
        let permit = manager.acquire_concurrency_permit(None).await;
        let mut read = std::pin::pin!(async {
            if newer {
                snap.get_newer_async(WRITE_CF, &key, 9).await
            } else {
                snap.get_async(WRITE_CF, &key, 0).await
            }
        });
        assert!(futures::poll!(read.as_mut()).is_pending());

        // Publish a newer version while the point read is waiting for the blob.
        super::put_write_cf_memtable_record(&shard.get_writable_mem_table(), &key, 12, 15);
        drop(permit);
        let item = read.await.unwrap();
        assert_eq!((item.version, item.get_value()), (15, b"value".as_slice()));
    });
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

#[test]
fn test_cold_history_miss_keeps_current_entry_readable() {
    use crate::{
        ConcatIterator, WRITE_CF,
        table::{Error::NotReady, IterStats, Iterator as _, with_not_ready_retry},
    };

    let engine = ia_history_fixture(true);
    let data = engine.get_shard(1).unwrap().get_data();
    let level = data.get_cf(WRITE_CF).get_level(1);
    let mut iter = ConcatIterator::new(level.clone(), false, false);
    block_on(with_not_ready_retry(|| iter.rewind())).unwrap();

    // A concat cursor exposes the SST's validity directly, without a heap.
    assert!(matches!(iter.next_version(), Err(NotReady(_))));
    assert!(iter.valid());
    assert_eq!(iter.key(), engine.key_builder().i_to_inner_key(1).as_ref());
    assert_eq!(iter.version(), 20);
    assert_eq!(iter.value().get_value(), b"current");

    let mut stats = IterStats::default();
    assert!(block_on(with_not_ready_retry(|| iter.seek_to_version(15, &mut stats))).unwrap());
    assert_eq!(iter.version(), 10);
    assert!(iter.value().is_blob_ref());
    assert_eq!(stats.keys, 1);
}

#[test]
fn test_row_iterator_repeated_next_resumes_at_unpublished_blob_version() {
    // The local SST can advance to the history entry. Only its blob is cold.
    let (engine, mut iter) = ia_history_blob_fixture(false);
    block_on(iter.rewind_async()).unwrap();
    assert_eq!(iter.val().unwrap(), b"current");

    // Retrying before the fill must report the same unfinished operation.
    for _ in 0..2 {
        assert!(matches!(iter.next(), Err(crate::table::Error::NotReady(_))));
    }
    block_on(iter.next_async()).unwrap();
    assert_eq!(iter.key(), engine.key_builder().i_to_outer_key(1));
    assert_eq!(iter.version(), 10);
    assert_eq!(iter.val().unwrap(), b"history");
    block_on(iter.next_async()).unwrap();
    assert!(!iter.valid());
}

#[test]
fn test_sync_position_resumes_at_cold_history_blob() {
    use crate::table::{Error::NotReady, with_not_ready_retry};

    for rewind in [false, true] {
        let engine = ia_history_fixture(false);
        let snap = engine.get_shard(1).unwrap().new_snap_access();
        let mut iter = snap.new_iterator(crate::WRITE_CF, false, false, Some(15), false);
        let key = engine.key_builder().i_to_outer_key(1);
        let position = |iter: &mut crate::read::Iterator| {
            if rewind {
                iter.rewind()
            } else {
                iter.seek(&key)
            }
        };

        // The SST history is local. Only the final value needs a fill.
        assert!(matches!(position(&mut iter), Err(NotReady(_))));
        assert!(!iter.valid());
        assert_eq!(iter.take_iter_stats().keys, 2);
        assert!(matches!(position(&mut iter), Err(NotReady(_))));
        block_on(with_not_ready_retry(|| position(&mut iter))).unwrap();
        assert_eq!(iter.take_iter_stats().keys, 0);
        assert_eq!(iter.key(), key);
        assert_eq!(iter.version(), 10);
        assert_eq!(iter.val().unwrap(), b"history");
    }
}

#[test]
fn test_sync_range_resume_preserves_seek_and_write_checkpoint() {
    use crate::table::{Error::NotReady, SnapVersion, with_not_ready_retry};

    for reuse in [false, true] {
        let engine = ia_history_fixture(false);
        let shard = engine.get_shard(1).unwrap();
        let snap = shard.new_snap_access();
        let mut iter = snap.new_iterator(crate::WRITE_CF, false, false, Some(15), false);
        let bound = |key| engine.key_builder().i_to_outer_key(key).into();
        if reuse {
            // The first range positions the children at key 1, outside the range.
            assert!(iter.set_range(bound(0), bound(1)).unwrap());
            assert!(!iter.valid());
        }
        assert!(matches!(
            iter.set_range(bound(1), bound(2)),
            Err(NotReady(_))
        ));
        assert!(!iter.valid());

        // The snapshot shares the writable memtable. A write finishing while
        // suspended must not be included in the original seek checkpoint.
        let mem = shard.get_writable_mem_table();
        let version = SnapVersion::new(100, 2);
        mem.begin_write(version);
        super::put_write_cf_memtable_record(&mem, &engine.key_builder().i_to_outer_key(2), 9, 10);
        mem.finish_write(version);

        let seeked = block_on(with_not_ready_retry(|| iter.set_range(bound(1), bound(2)))).unwrap();
        assert_eq!(seeked, !reuse);
        assert_eq!(iter.val().unwrap(), b"history");
        iter.next().unwrap();
        assert!(!iter.valid());
        assert!(iter.set_range(bound(2), bound(3)).unwrap());
        assert_eq!(iter.key(), engine.key_builder().i_to_outer_key(2));
        assert_eq!(iter.val().unwrap(), b"value");
    }
}

#[rstest::rstest]
#[case::seek(false)]
#[case::rewind(true)]
fn test_superseding_range_miss_uses_last_completed_bounds(#[case] rewind: bool) {
    use crate::{WRITE_CF, table::Error::NotReady};

    let engine = ia_history_fixture(true);
    let shard = engine.get_shard(1).unwrap();
    let mem = shard.get_writable_mem_table();
    let key = |i| engine.key_builder().i_to_outer_key(i);
    let bound = |i| key(i).into();
    for i in [0, 2, 3] {
        super::put_write_cf_memtable_record(&mem, &key(i), 9, 10);
    }
    let snap = shard.new_snap_access();
    let check = |previous_range: bool| {
        let mut iter = snap.new_iterator(WRITE_CF, false, false, Some(15), false);
        if previous_range {
            block_on(iter.set_range_async(bound(2), bound(3))).unwrap();
        }
        assert!(matches!(
            iter.set_range(bound(1), bound(2)),
            Err(NotReady(_))
        ));
        assert!(!iter.valid());
        if rewind {
            block_on(iter.rewind_async()).unwrap();
        } else {
            block_on(iter.seek_async(&key(2))).unwrap();
        }
        assert!(iter.valid());
        assert_eq!(
            iter.key(),
            key(if rewind && !previous_range { 0 } else { 2 })
        );
        if previous_range {
            iter.next().unwrap();
            assert!(!iter.valid());
        }
    };

    // Stop at the current block, then the history block, then the blob.
    // The replacement must see the same bounds at every suspension point.
    check(false);
    let mut current = snap.new_iterator(WRITE_CF, false, false, None, false);
    block_on(current.seek_async(&key(1))).unwrap();
    assert_eq!(current.version(), 20);
    check(false);
    let mut warm = snap.new_iterator_skip_blob(WRITE_CF, false, false, Some(15), false);
    block_on(warm.seek_async(&key(1))).unwrap();
    assert_eq!(warm.version(), 10);
    check(false);
    check(true);
}

#[rstest::rstest]
#[case::seek(false)]
#[case::rewind(true)]
fn test_forward_upper_bound_stays_available_to_adjacent_range(#[case] rewind: bool) {
    let (engine, mut iter) = ia_history_blob_fixture(false);
    let key = |i| engine.key_builder().i_to_outer_key(i);
    let bound = |i| key(i).into();
    iter.set_range(bound(0), bound(1)).unwrap();
    if rewind {
        iter.rewind().unwrap();
    } else {
        iter.seek(&key(1)).unwrap();
    }
    assert!(!iter.valid());

    assert!(!iter.set_range(bound(1), bound(2)).unwrap());
    assert!(iter.valid());
    assert_eq!(iter.key(), key(1));
    assert_eq!(iter.val().unwrap(), b"current");
}

#[test]
fn test_changed_position_discards_suspended_blob_read() {
    use crate::table::Error::NotReady;

    let engine = ia_history_fixture(false);
    let snap = engine.get_shard(1).unwrap().new_snap_access();
    let mut iter = snap.new_iterator(crate::WRITE_CF, false, false, Some(15), false);
    let key = |i| engine.key_builder().i_to_outer_key(i);
    let bound = |i| key(i).into();
    assert!(matches!(iter.seek(&key(1)), Err(NotReady(_))));
    iter.seek(&key(2)).unwrap();
    assert!(!iter.valid());

    assert!(matches!(iter.rewind(), Err(NotReady(_))));
    assert!(iter.set_range(bound(2), bound(3)).unwrap());
    assert!(!iter.valid());

    assert!(matches!(
        iter.set_range(bound(1), bound(3)),
        Err(NotReady(_))
    ));
    assert!(iter.set_range(bound(2), bound(3)).unwrap());
    assert!(!iter.valid());
    assert!(matches!(
        iter.set_range(bound(0), bound(2)),
        Err(NotReady(_))
    ));
    assert!(iter.set_range(bound(0), bound(1)).unwrap());
    assert!(!iter.valid());
}

#[rstest::rstest]
#[case::set_range(false)]
#[case::seek(true)]
fn test_new_range_repositions_after_not_ready(#[case] seek: bool) {
    use crate::{EXTRA_CF, LOCK_CF, ShardCf, ShardCfBuilder, ShardDataBuilder, WRITE_CF};

    let (engine, _) = new_test_engine_opt(true, 256, "");
    let manager = engine.new_ia_manager(IaManagerOptionsBuilder::default().build().unwrap());
    let kb = engine.key_builder();
    let mut cf = ShardCfBuilder::new(WRITE_CF);
    let local = new_table(&engine, 101, 1, 2, 100, false, &mut vec![]);
    let cold = new_table(&engine, 102, 4, 5, 100, false, &mut vec![]);
    cf.add_table(local, 1);
    cf.add_table(convert_local_sst_to_ia(&cold, manager), 1);
    let shard = engine.get_shard(1).unwrap();
    let mut data = ShardDataBuilder::new(shard.get_data());
    data.set_cfs([cf.build(), ShardCf::new(LOCK_CF), ShardCf::new(EXTRA_CF)]);
    shard.set_data(data.build());
    let mem = shard.get_writable_mem_table();
    super::put_write_cf_memtable_record(&mem, &kb.i_to_outer_key(1), 199, 200);
    super::put_write_cf_memtable_record(&mem, &kb.i_to_outer_key(4), 19, 20);

    let snap = shard.new_snap_access();
    let mut iter = snap.new_iterator(WRITE_CF, false, false, None, false);
    let bound = |key| kb.i_to_outer_key(key).into();
    iter.set_range(bound(1), bound(2)).unwrap();
    assert_eq!(iter.version(), 200);

    // The memtable reaches key 4 before the SST seek misses. The range
    // change must include the SST's newer version.
    let result = if seek {
        iter.seek(&kb.i_to_outer_key(4))
    } else {
        iter.set_range(bound(4), bound(5)).map(|_| ())
    };
    assert!(matches!(result, Err(crate::table::Error::NotReady(_))));
    assert!(!iter.valid());

    assert!(block_on(iter.set_range_async(bound(4), bound(5))).unwrap());
    assert_eq!(iter.key(), kb.i_to_outer_key(4));
    assert_eq!(iter.version(), 100);
}

#[rstest::rstest]
#[case::seek(false)]
#[case::set_range(true)]
fn test_row_iterator_reposition_abandons_pending_next(#[case] reset_range: bool) {
    let (engine, mut iter) = ia_history_blob_fixture(true);
    let kb = engine.key_builder();
    block_on(iter.set_range_async(kb.i_to_outer_key(1).into(), kb.i_to_outer_key(2).into()))
        .unwrap();
    assert!(matches!(iter.next(), Err(crate::table::Error::NotReady(_))));

    if reset_range {
        // Even an adjacent range must position all partially advanced children.
        assert!(
            block_on(
                iter.set_range_async(kb.i_to_outer_key(2).into(), kb.i_to_outer_key(3).into())
            )
            .unwrap()
        );
    } else {
        block_on(iter.seek_async(&kb.i_to_outer_key(2))).unwrap();
    }
    assert!(!iter.valid());
    block_on(iter.next_async()).unwrap();
    assert!(!iter.valid());
}

#[test]
fn test_row_iterator_missing_ia_blob_returns_fill_error() {
    let (engine, mut iter) = ia_history_blob_fixture(true);
    block_on(engine.fs.permanently_remove(
        102,
        crate::dfs::Options::default().with_type(crate::dfs::FileType::Blob),
    ))
    .unwrap();
    let kb = engine.key_builder();
    let bound = |key| kb.i_to_outer_key(key).into();
    block_on(iter.set_range_async(bound(1), bound(2))).unwrap();
    assert_eq!(iter.val().unwrap(), b"current");
    let err = block_on(iter.next_async()).unwrap_err();
    assert!(matches!(err, crate::table::Error::Io(_)), "{:?}", err);
    assert!(!iter.valid());

    // A terminal fill error abandons next and requires full repositioning.
    assert!(block_on(iter.set_range_async(bound(2), bound(3))).unwrap());
    assert!(!iter.valid());
}

#[rstest::rstest]
#[case::forward_tombstones(false, false)]
#[case::reverse_tombstones(true, false)]
#[case::forward_newer_versions(false, true)]
#[case::reverse_newer_versions(true, true)]
fn test_row_iterator_releases_completed_cold_block_fills(
    #[case] reversed: bool,
    #[case] newer_versions: bool,
    #[values(false, true)] outer_retry: bool,
) {
    use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

    use bytes::Bytes;

    use crate::{
        EXTRA_CF, LOCK_CF, ShardCf, ShardCfBuilder, ShardDataBuilder, WRITE_CF,
        table::{
            BIT_DELETE, ChecksumType, LZ4_COMPRESSION, Result, Value,
            file::{FileMmapGuard, MmapData},
            sstable::Builder,
        },
    };

    struct ColdFile {
        inner: InMemFile,
        live_fills: Arc<AtomicUsize>,
        fills: AtomicUsize,
    }

    struct Fill {
        data: Bytes,
        live_fills: Arc<AtomicUsize>,
    }

    impl AsRef<[u8]> for Fill {
        fn as_ref(&self) -> &[u8] {
            &self.data
        }
    }

    impl Drop for Fill {
        fn drop(&mut self) {
            self.live_fills.fetch_sub(1, Relaxed);
        }
    }

    #[async_trait::async_trait]
    impl File for ColdFile {
        fn id(&self) -> u64 {
            self.inner.id()
        }

        fn size(&self) -> u64 {
            self.inner.size()
        }

        fn is_sync(&self) -> bool {
            false
        }

        fn read(&self, off: u64, len: usize) -> Result<Bytes> {
            self.inner.read(off, len)
        }

        async fn read_async(&self, off: u64, len: usize) -> Result<Bytes> {
            let data = self.inner.read_async(off, len).await?;
            // Decompression owns its output independently. No previous raw
            // fill should still be live when loading the next block.
            assert_eq!(self.live_fills.fetch_add(1, Relaxed), 0);
            self.fills.fetch_add(1, Relaxed);
            Ok(Bytes::from_owner(Fill {
                data,
                live_fills: self.live_fills.clone(),
            }))
        }

        fn read_at(&self, buf: &mut [u8], off: u64) -> Result<()> {
            self.inner.read_at(buf, off)
        }

        fn read_table_meta(&self, off: u64, len: usize) -> Result<Bytes> {
            self.inner.read_table_meta(off, len)
        }

        fn mmap(&self) -> Result<MmapData> {
            self.inner.mmap()
        }

        fn mmap2(&self) -> Result<Bytes> {
            self.inner.mmap2()
        }

        async fn mmap_range(&self, off: u64, len: usize) -> Result<(Bytes, FileMmapGuard)> {
            self.inner.mmap_range(off, len).await
        }

        fn storage_class(&self) -> schema::schema::StorageClass {
            self.inner.storage_class()
        }

        fn as_any(self: Arc<Self>) -> Arc<dyn std::any::Any + Send + Sync> {
            self
        }
    }

    let (engine, _) = new_test_engine_opt(true, 256, "");
    let kb = engine.key_builder();
    let mut builder = Builder::new(101, 256, LZ4_COMPRESSION, 0, ChecksumType::Crc32, None);
    for i in 0..=22 {
        let key = kb.i_to_inner_key(i);
        // Only keys 0, 11 and 22 are visible. The gaps span cold blocks
        // even when every skipped key has history but no tombstone.
        let entries: &[(u8, u64)] = if matches!(i, 0 | 11 | 22) {
            &[(0, 10)]
        } else if newer_versions {
            &[(0, 40), (0, 30)]
        } else {
            &[(BIT_DELETE, 10)]
        };
        let payload = [i as u8; 180];
        for &(meta, version) in entries {
            let val = Value::new_with_meta_version(meta, version, 0, &payload);
            builder.add(key.as_ref(), &val, None).unwrap();
        }
    }
    let mut bytes = Vec::new();
    builder.finish(0, &mut bytes).unwrap();
    let bytes = Bytes::from(bytes);
    let prefix = SsTable::new(
        Arc::new(InMemFile::new_async_only(102, bytes.clone())),
        BlockCache::None,
        cloud_encryption::EncryptionState::Disabled,
    )
    .unwrap();
    let file = Arc::new(ColdFile {
        inner: InMemFile::new_async_only(101, bytes),
        live_fills: Arc::new(AtomicUsize::new(0)),
        fills: AtomicUsize::new(0),
    });
    let cold = SsTable::new(
        file.clone(),
        BlockCache::None,
        cloud_encryption::EncryptionState::Disabled,
    )
    .unwrap();
    let mut cf = ShardCfBuilder::new(WRITE_CF);
    cf.add_table(cold, 1);
    let shard = engine.get_shard(1).unwrap();
    let mut data = ShardDataBuilder::new(shard.get_data());
    data.set_cfs([cf.build(), ShardCf::new(LOCK_CF), ShardCf::new(EXTRA_CF)]);
    shard.set_data(data.build());
    let snap = shard.new_snap_access();
    let mut iter = snap.new_iterator(WRITE_CF, reversed, false, Some(20), false);

    block_on(async {
        let first_hidden = if reversed { 21 } else { 1 };
        let last = if reversed { 0 } else { 22 };
        let check_scan = |iter: &mut crate::read::Iterator, key, max_keys: usize| {
            assert!(iter.valid());
            assert_eq!(iter.key(), kb.i_to_outer_key(key));
            assert_eq!(iter.met_newer_ts(), newer_versions);
            assert_eq!(
                iter.take_skipped_tombstones(),
                if newer_versions { 0 } else { 10 }
            );
            let history = if newer_versions { 10 } else { 0 };
            assert!(iter.take_iter_stats().keys <= max_keys + history);
            assert_eq!(file.live_fills.load(Relaxed), 0);
            assert!(file.fills.swap(0, Relaxed) > 1);
        };

        let first_key = kb.i_to_outer_key(first_hidden);
        // Start the seek outside the caller's retry scope. Its completed
        // steps must release their own fills and preserve the prefix read.
        assert!(matches!(
            iter.seek(&first_key),
            Err(crate::table::Error::NotReady(_))
        ));
        let mut prefix_misses = 0;
        crate::table::with_not_ready_retry(|| {
            let mut prefix_iter = prefix.new_iterator(false, false);
            prefix_iter.rewind().inspect_err(|_| prefix_misses += 1)?;
            iter.seek(&first_key)
        })
        .await
        .unwrap();
        assert_eq!(prefix_misses, 1);
        check_scan(&mut iter, 11, 11);
        if outer_retry {
            // The caller may already have started the advance synchronously.
            assert!(matches!(iter.next(), Err(crate::table::Error::NotReady(_))));
            let mut prefix_misses = 0;
            crate::table::with_not_ready_retry(|| {
                let mut prefix_iter = prefix.new_iterator(false, false);
                prefix_iter.rewind().inspect_err(|_| prefix_misses += 1)?;
                iter.next()
            })
            .await
            .unwrap();
            assert_eq!(prefix_misses, 1);
        } else {
            iter.next_async().await.unwrap();
        }
        check_scan(&mut iter, last, 11);

        let (lower, upper) = if reversed { (11, 22) } else { (1, 12) };
        let bound = |i| kb.i_to_outer_key(i).into();
        crate::table::with_not_ready_retry(|| iter.set_range(bound(lower), bound(upper)))
            .await
            .unwrap();
        check_scan(&mut iter, 11, 12);
        crate::table::with_not_ready_retry(|| iter.rewind())
            .await
            .unwrap();
        check_scan(&mut iter, 11, 12);

        // Seeking from outside the range starts at the same bound as rewind.
        let outside = kb.i_to_outer_key(if reversed { 23 } else { 0 });
        iter.seek_async(&outside).await.unwrap();
        check_scan(&mut iter, 11, 12);

        // A prefix probe must keep its cursor across the tombstones. The
        // cold file rejects a new fill while the previous one is retained.
        if !newer_versions {
            assert!(
                !snap
                    .has_data_in_prefix_async(&kb.i_to_outer_key(1))
                    .await
                    .unwrap()
            );
            assert!(file.fills.swap(0, Relaxed) > 1);
            assert_eq!(file.live_fills.load(Relaxed), 0);
        }

        // Probe across cold blocks without resolving hidden rows. A short
        // budget must fall back to a seek exactly once, even across fills.
        let boundary = kb.i_to_outer_key(if reversed { 12 } else { 11 });
        for limit in [4, 11] {
            let mut skip = snap.new_iterator(WRITE_CF, reversed, false, Some(20), false);
            skip.rewind_async().await.unwrap();
            skip.take_iter_stats();
            let seeked = if outer_retry {
                crate::table::with_not_ready_retry(|| skip.advance_to(&boundary, limit))
                    .await
                    .unwrap()
            } else {
                skip.advance_to_async(&boundary, limit).await.unwrap()
            };
            assert_eq!(seeked, limit == 4);
            assert!(skip.valid());
            assert_eq!(skip.key(), kb.i_to_outer_key(11));
            // A reverse seek lands on the exclusive boundary before advancing.
            let extra = if seeked { 1 + usize::from(reversed) } else { 0 };
            assert_eq!(skip.iter_stats().keys, limit + extra);
            assert!(!skip.met_newer_ts());
            assert_eq!(skip.take_skipped_tombstones(), 0);
            assert_eq!(file.live_fills.load(Relaxed), 0);
        }
    });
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
