// Copyright 2026 PingCAP, Inc.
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

use std::{
    fs::{self, File},
    io::BufReader,
    os::unix::fs::FileExt,
    path::Path,
};

use raft_proto::eraftpb::Entry;
use rfengine::{BATCH_HEADER_SIZE, RfEngine, RfEngineConfig, iterator::WalIterator};
use tikv_util::config::ReadableSize;

use super::*;
use crate::store::tests::MockTransport;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CrashImage {
    BeforeWrite,
    EmptyNewEpoch,
    ChecksumInvalidBatch,
    CompleteBatch,
}

fn copy_engine_files(source: &Path, destination: &Path) {
    // Replace the image, including removal of epochs absent from its source.
    // Overlaying an older secondary WAL would retain a later rotated file.
    for entry in fs::read_dir(destination).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_some_and(|ext| ext == "wal")
            || path.file_name().is_some_and(|name| name == "MANIFEST")
        {
            fs::remove_file(path).unwrap();
        }
    }
    for entry in fs::read_dir(source).unwrap() {
        let entry = entry.unwrap();
        let path = entry.path();
        if path.extension().is_some_and(|ext| ext == "wal") || entry.file_name() == "MANIFEST" {
            fs::copy(&path, destination.join(entry.file_name())).unwrap();
        }
    }
}

fn predecessor(index: u64) -> Entry {
    Entry {
        index,
        term: 1,
        data: b"durable predecessor".to_vec().into(),
        ..Default::default()
    }
}

fn wal_layout(root: &Path, double: bool, rotate: bool) -> RfEngineConfig {
    let mut cfg = RfEngineConfig::default();
    cfg.disable_compaction = true;
    cfg.target_file_size = ReadableSize::kb(if rotate { 16 } else { 64 });
    cfg.wal_sync_dir = root.join("primary").display().to_string();
    if double {
        cfg.wal_secondary_dir = root.join("secondary").display().to_string();
    }
    cfg
}

fn copy_layout(source: &Path, target: &Path, double: bool) {
    for dir in if double {
        &["data", "primary", "secondary"][..]
    } else {
        &["data", "primary"][..]
    } {
        fs::create_dir_all(target.join(dir)).unwrap();
        copy_engine_files(&source.join(dir), &target.join(dir));
    }
}

fn damage_tail(dir: &Path, epoch: u32, offset: u64, image: CrashImage, slots: usize) {
    let path = dir.join(format!("{}.wal", epoch as usize % slots));
    let file = File::options().read(true).write(true).open(path).unwrap();
    if image == CrashImage::EmptyNewEpoch {
        file.write_all_at(&[0; BATCH_HEADER_SIZE], offset).unwrap();
    } else {
        assert_eq!(image, CrashImage::ChecksumInvalidBatch);
        let mut byte = [0];
        file.read_exact_at(&mut byte, offset + BATCH_HEADER_SIZE as u64)
            .unwrap();
        file.write_all_at(&[byte[0] ^ 0x80], offset + BATCH_HEADER_SIZE as u64)
            .unwrap();
    }
    file.sync_all().unwrap();
}

#[test]
fn test_io_barrier_recovers_divergent_sync_and_async_wals() {
    let mut images = 0;
    for double in [false, true] {
        for fairness in [false, true] {
            for rotate in [false, true] {
                let root = tempfile::tempdir().unwrap();
                let cfg = wal_layout(root.path(), double, rotate);
                let data = root.path().join("data");
                let engine = RfEngine::open(&data, &cfg, None, None).unwrap();
                let (_, initial_offset) = engine.get_epoch_offset();
                for index in [1, 2] {
                    let mut wb = WriteBatch::new();
                    wb.append_raft_log(10, 100, 42, &predecessor(index));
                    engine.write(wb).unwrap();
                }
                let (previous_epoch, previous_offset) = engine.get_epoch_offset();
                // Finish both physical writers before making immutable images.
                engine.close_writer();
                drop(engine);
                let before = tempfile::tempdir().unwrap();
                copy_layout(root.path(), before.path(), double);
                let engine = RfEngine::open(&data, &cfg, None, None).unwrap();
                let (peer_tx, _peer_rx) = crate::raft_router_peer_channel(0);
                let (store_tx, _store_rx) = tikv_util::mpsc::unbounded();
                let router = RaftRouter::new(peer_tx, store_tx);
                let (mut worker, tx) = IoWorker::new(
                    engine.clone(),
                    router,
                    Box::new(MockTransport::new()),
                    usize::MAX,
                    Duration::ZERO,
                    0,
                    false,
                    Arc::new(AtomicU64::new(0)),
                    fairness,
                );
                let mut batch = PersistBatch::new();
                for (peer, value) in [(20, b"left".as_slice()), (30, b"right".as_slice())] {
                    batch
                        .unclassified_writes()
                        .set_state(peer, peer * 10, 42, b"barrier", value);
                }
                engine.apply(&batch);
                tx.send(Some(IoWorkerTask::PersistUnits(build_persist_units(
                    batch, fairness,
                ))))
                .unwrap();
                tx.send(None).unwrap();
                worker.run();
                let (epoch, _) = engine.get_epoch_offset();
                assert_eq!(epoch, previous_epoch + u32::from(rotate));
                let offset = if rotate {
                    initial_offset
                } else {
                    previous_offset
                };
                engine.close_writer();
                drop(worker);
                drop(engine);
                // Populate the async image as if its background writer caught up.
                // It will then be deliberately made stale or corrupt below.
                if !double {
                    copy_engine_files(&root.path().join("primary"), &data);
                }
                let damaged_copies: &[&[&str]] = if double {
                    &[&["primary"], &["secondary"], &["primary", "secondary"]]
                } else {
                    &[&["data"], &["primary"]]
                };
                for lagging in damaged_copies {
                    for fault in [
                        CrashImage::BeforeWrite,
                        CrashImage::ChecksumInvalidBatch,
                        CrashImage::EmptyNewEpoch,
                    ] {
                        if fault == CrashImage::EmptyNewEpoch && !rotate {
                            continue;
                        }
                        let recovered = tempfile::tempdir().unwrap();
                        copy_layout(root.path(), recovered.path(), double);
                        for dir in *lagging {
                            let lagging_dir = recovered.path().join(dir);
                            if fault == CrashImage::BeforeWrite {
                                copy_engine_files(&before.path().join(dir), &lagging_dir);
                            } else {
                                damage_tail(
                                    &lagging_dir,
                                    epoch,
                                    offset,
                                    fault,
                                    cfg.epoch_rotate_len,
                                );
                            }
                        }
                        let durable = if double {
                            lagging.len() == 1
                        } else {
                            !lagging.contains(&"primary")
                        };
                        for reopen in 0..2 {
                            let reopen_cfg = wal_layout(recovered.path(), double, rotate);
                            let reopened = RfEngine::open(
                                &recovered.path().join("data"),
                                &reopen_cfg,
                                None,
                                None,
                            )
                            .unwrap();
                            for index in [1, 2] {
                                assert_eq!(
                                    reopened.get_raft_entry(10, index),
                                    Some(predecessor(index))
                                );
                            }
                            for (peer, expected) in
                                [(20, b"left".as_slice()), (30, b"right".as_slice())]
                            {
                                assert_eq!(
                                    reopened.get_state(peer, b"barrier").as_deref(),
                                    durable.then_some(expected),
                                    "double={double}, fairness={fairness}, rotate={rotate}, lagging={lagging:?}, fault={fault:?}, reopen={reopen}"
                                );
                            }
                            reopened.close_writer();
                            drop(reopened);
                        }
                        images += 1;
                    }
                }
            }
        }
    }
    assert_eq!(images, 50);
    println!("checked {images} divergent WAL images, two reopens each");
}

#[test]
fn test_io_worker_recovers_atomic_barrier_across_wal_append_faults() {
    let mut checked_images = 0;
    for fairness in [false, true] {
        for rotate in [false, true] {
            // The two small predecessor batches fit in 16 KiB with the WAL
            // header. In the rotation case the next batch needs a new epoch.
            let mut cfg = RfEngineConfig::default();
            cfg.target_file_size = ReadableSize::kb(if rotate { 16 } else { 64 });
            cfg.disable_compaction = true;
            let original = tempfile::tempdir().unwrap();
            let engine = RfEngine::open(original.path(), &cfg, None, None).unwrap();
            let (_, first_batch_offset) = engine.get_epoch_offset();
            for index in [1, 2] {
                let mut wb = WriteBatch::new();
                wb.append_raft_log(10, 100, 42, &predecessor(index));
                engine.write(wb).unwrap();
            }
            let (old_epoch, old_offset) = engine.get_epoch_offset();
            let before = tempfile::tempdir().unwrap();
            copy_engine_files(original.path(), before.path());

            let (peer_sender, _peer_receiver) = crate::raft_router_peer_channel(0);
            let (store_sender, _store_receiver) = tikv_util::mpsc::unbounded();
            let (mut worker, sender) = IoWorker::new(
                engine.clone(),
                RaftRouter::new(peer_sender, store_sender),
                Box::new(MockTransport::new()),
                usize::MAX,
                Duration::ZERO,
                0,
                false,
                Arc::new(AtomicU64::new(0)),
                fairness,
            );
            let mut barrier = PersistBatch::new();
            barrier
                .unclassified_writes()
                .set_state(20, 200, 42, b"barrier", b"left");
            barrier
                .unclassified_writes()
                .set_state(30, 300, 44, b"barrier", b"right");
            engine.apply(&barrier);
            sender
                .send(Some(IoWorkerTask::PersistUnits(build_persist_units(
                    barrier, fairness,
                ))))
                .unwrap();
            sender.send(None).unwrap();
            worker.run();
            let (epoch, _) = engine.get_epoch_offset();
            assert_eq!(epoch, old_epoch + u32::from(rotate));
            let batch_offset = if rotate {
                first_batch_offset
            } else {
                old_offset
            };
            drop(worker);
            drop(engine);

            for image in [
                CrashImage::BeforeWrite,
                CrashImage::EmptyNewEpoch,
                CrashImage::ChecksumInvalidBatch,
                CrashImage::CompleteBatch,
            ] {
                if image == CrashImage::EmptyNewEpoch && !rotate {
                    continue;
                }
                let recovered = tempfile::tempdir().unwrap();
                let source = if image == CrashImage::BeforeWrite {
                    before.path()
                } else {
                    original.path()
                };
                copy_engine_files(source, recovered.path());
                let wal = recovered
                    .path()
                    .join(format!("{}.wal", epoch as usize % cfg.epoch_rotate_len));
                let read_wal = || {
                    WalIterator::new_from_reader(
                        BufReader::new(File::open(&wal).unwrap()),
                        epoch,
                        0,
                    )
                    .iterate_write_batch(|_| {})
                };
                match image {
                    CrashImage::EmptyNewEpoch | CrashImage::ChecksumInvalidBatch => {
                        let file = File::options().read(true).write(true).open(&wal).unwrap();
                        let mut header_epoch = [0; 4];
                        file.read_exact_at(&mut header_epoch, batch_offset).unwrap();
                        assert_eq!(u32::from_le_bytes(header_epoch), epoch);
                        if image == CrashImage::EmptyNewEpoch {
                            file.write_all_at(&[0; BATCH_HEADER_SIZE], batch_offset)
                                .unwrap();
                        } else {
                            // Keep the real record header and preallocated length.
                            // Only the last record's payload fails its checksum.
                            let offset = batch_offset + BATCH_HEADER_SIZE as u64;
                            let mut byte = [0];
                            file.read_exact_at(&mut byte, offset).unwrap();
                            file.write_all_at(&[byte[0] ^ 0x80], offset).unwrap();
                        }
                        file.sync_all().unwrap();
                        if image == CrashImage::ChecksumInvalidBatch {
                            assert!(matches!(
                                read_wal(),
                                Err(rfengine::Error::Corruption { offset, .. })
                                    if offset == batch_offset
                            ));
                        }
                    }
                    CrashImage::BeforeWrite | CrashImage::CompleteBatch => {}
                }

                // In the bad-tail case the first reopen repairs the record;
                // the second must recover the same committed prefix.
                for _ in 0..2 {
                    let reopened = RfEngine::open(recovered.path(), &cfg, None, None).unwrap();
                    for index in [1, 2] {
                        assert_eq!(reopened.get_raft_entry(10, index), Some(predecessor(index)));
                    }
                    for (peer, value) in [(20, &b"left"[..]), (30, &b"right"[..])] {
                        assert_eq!(
                            reopened.get_state(peer, b"barrier").as_deref(),
                            (image == CrashImage::CompleteBatch).then_some(value),
                            "fairness={fairness}, rotate={rotate}, image={image:?}, peer={peer}"
                        );
                    }
                    drop(reopened);
                    if image == CrashImage::ChecksumInvalidBatch {
                        read_wal().unwrap();
                    }
                }
                checked_images += 1;
            }
        }
    }
    assert_eq!(checked_images, 14);
    println!("checked {checked_images}/14 WAL append images, two reopens each");
}

#[test]
fn test_persist_error_does_not_acknowledge_ready() {
    for fair in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = RfEngineConfig::default();
        cfg.set_max_batch_size_for_test(ReadableSize(256));
        let engine = RfEngine::open(dir.path(), &cfg, None, None).unwrap();
        let (peer_tx, peer_rx) = crate::raft_router_peer_channel(0);
        let (store_tx, _store_rx) = tikv_util::mpsc::unbounded();
        let progress = Arc::new(AtomicU64::new(0));
        let (mut worker, tx) = IoWorker::new(
            engine.clone(),
            RaftRouter::new(peer_tx, store_tx),
            Box::new(MockTransport::new()),
            usize::MAX,
            Duration::ZERO,
            0,
            false,
            progress.clone(),
            fair,
        );
        let mut batch = PersistBatch::new();
        batch
            .unclassified_writes()
            .set_state(10, 100, 42, b"too-large", &[1; 4096]);
        batch.record_ready(
            PersistReady {
                region_id: 100,
                peer_id: 10,
                keyspace_id: 42,
                ready_number: 1,
                _commit_idx: 1,
                check_merge_after_persist: false,
                raft_messages: vec![],
            },
            vec![],
        );
        engine.apply(&batch);
        tx.send(Some(IoWorkerTask::PersistUnits(build_persist_units(
            batch, fair,
        ))))
        .unwrap();
        tx.send(None).unwrap();
        let panic =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| worker.run())).unwrap_err();
        assert!(
            panic
                .downcast_ref::<String>()
                .unwrap()
                .contains("MaxBatchSizeExceeded")
        );
        assert_eq!(progress.load(Ordering::Relaxed), 0);
        peer_rx.try_recv().unwrap_err();
        drop(worker);
        drop(engine);
        let reopened = RfEngine::open(dir.path(), &cfg, None, None).unwrap();
        assert!(reopened.get_state(10, b"too-large").is_none());
    }
}

fn data_entry(index: u64) -> Entry {
    let mut entry = predecessor(index);
    entry.context = ProposalContext::INDEPENDENT_PEER_PERSIST.to_vec().into();
    entry
}

fn io_ready(
    engine: &RfEngine,
    fair: bool,
    number: u64,
    entry: Option<Entry>,
    barrier: bool,
) -> IoWorkerTask {
    let mut batch = PersistBatch::new();
    if let Some(entry) = entry {
        batch.append_raft_log(10, 100, 42, &entry);
    }
    if barrier {
        let release = DependencyRelease::test_release(100, 200);
        assert!(engine.add_dependent(release.edge.split_dependency()));
        batch.defer_remove_dependent(release);
        batch
            .unclassified_writes()
            .set_state(20, 200, 43, b"fence", b"persisted");
    }
    batch.record_ready(
        PersistReady {
            region_id: 100,
            peer_id: 10,
            keyspace_id: 42,
            ready_number: number,
            _commit_idx: 0,
            check_merge_after_persist: false,
            raft_messages: vec![],
        },
        vec![],
    );
    engine.apply(&batch);
    let units = build_persist_units(batch, fair);
    assert_eq!(units.0.len(), 1);
    assert_eq!(units.0[0].keyspace_id.is_none(), !fair || barrier);
    IoWorkerTask::PersistUnits(units)
}

#[test]
fn test_zero_batch_target_drains_ready_only_and_barrier_in_order() {
    for fair in [false, true] {
        for online in [false, true] {
            for stop in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                let cfg = RfEngineConfig::default();
                let engine = RfEngine::open(dir.path(), &cfg, None, None).unwrap();
                let (peer_tx, peer_rx) = crate::raft_router_peer_channel(0);
                let (store_tx, _store_rx) = tikv_util::mpsc::unbounded();
                let (mut worker, tx) = IoWorker::new(
                    engine.clone(),
                    RaftRouter::new(peer_tx, store_tx),
                    Box::new(MockTransport::new()),
                    if online { usize::MAX } else { 0 },
                    Duration::ZERO,
                    0,
                    false,
                    Arc::new(AtomicU64::new(0)),
                    fair,
                );
                if online {
                    tx.send(Some(IoWorkerTask::UpdateConfig {
                        max_batch_size: Some(0),
                        min_write_duration: None,
                    }))
                    .unwrap();
                }
                for (number, index, barrier) in [
                    (1, Some(1), false),
                    (2, None, false),
                    (3, None, true),
                    (4, Some(2), false),
                ] {
                    tx.send(Some(io_ready(
                        &engine,
                        fair,
                        number,
                        index.map(data_entry),
                        barrier,
                    )))
                    .unwrap();
                }
                if stop {
                    tx.send(None).unwrap();
                }
                drop(tx);
                worker.run();
                assert_eq!(worker.max_batch_size, 0);
                assert_eq!(worker.batch_seq, 4);
                assert!(!engine.has_dependents(100));
                for number in 1..=4 {
                    let (region, msg) = peer_rx.try_recv().unwrap();
                    let PeerMsg::Persisted(ready) = *msg else {
                        panic!("unexpected completion")
                    };
                    assert_eq!(
                        (region, ready.peer_id, ready.ready_number),
                        (100, 10, number)
                    );
                }
                peer_rx.try_recv().unwrap_err();
                drop(worker);
                engine.stop_worker(false);
                engine.close_writer();
                drop(engine);
                let reopened = RfEngine::open(dir.path(), &cfg, None, None).unwrap();
                for index in [1, 2] {
                    assert_eq!(reopened.get_raft_entry(10, index), Some(data_entry(index)));
                }
                assert_eq!(
                    reopened.get_state(20, b"fence").as_deref(),
                    Some(&b"persisted"[..])
                );
            }
        }
    }
}

const EXIT_WHILE_WAITING: i32 = 85;
const RING_CHILD: &str = "RFSTORE_TEST_WAL_RING_CHILD_DIR";

fn exercise_wal_ring(root: &Path, fair: bool, double: bool, barrier_first: bool, crash: bool) {
    use std::sync::mpsc;

    let mut cfg = wal_layout(root, double, true);
    cfg.disable_compaction = false;
    // Seal the first slot on both writers before taking a byte-for-byte
    // reference. A double write returns after only its first completion.
    let data = root.join("data");
    let append = |engine: &RfEngine, index| {
        let mut wb = WriteBatch::new();
        wb.append_raft_log(10, 100, 42, &predecessor(index));
        engine.write(wb).unwrap();
    };
    {
        let engine = RfEngine::open(&data, &cfg, None, None).unwrap();
        append(&engine, 1);
        append(&engine, 2);
        engine.stop_worker(false);
        engine.close_writer();
    }
    let engine = RfEngine::open(&data, &cfg, None, None).unwrap();
    // Hold the service thread before the first Rotate. Real sync writers can fill
    // the ring, but no compaction can make the first slot safe to reuse yet.
    let (entered, started) = mpsc::channel();
    let (release, held) = mpsc::channel();
    let timeout = Duration::from_secs(30);
    engine.get_wal_progress(Box::new(move |result| {
        result.unwrap();
        entered.send(()).unwrap();
        let _ = held.recv_timeout(timeout);
    }));
    started.recv_timeout(timeout).unwrap();
    // Each small append occupies one aligned block. The 16 KiB fixture fits
    // two such batches per epoch, as in the divergent-WAL image regression.
    let prefix = 2 * cfg.epoch_rotate_len as u64;
    for index in 3..=prefix {
        append(&engine, index);
    }
    assert_eq!(engine.get_epoch_offset().0 as usize, cfg.epoch_rotate_len);
    assert_eq!(
        engine.pending_compaction_wals() as usize,
        cfg.epoch_rotate_len - 1
    );
    let first_slots = || {
        ["primary", "secondary"]
            .iter()
            .take(1 + usize::from(double))
            .map(|dir| fs::read(root.join(dir).join("1.wal")).unwrap())
            .collect::<Vec<_>>()
    };
    let original = first_slots();
    let (peer_tx, peer_rx) = crate::raft_router_peer_channel(0);
    let (store_tx, _store_rx) = tikv_util::mpsc::unbounded();
    let progress = Arc::new(AtomicU64::new(0));
    let (mut worker, tx) = IoWorker::new(
        engine.clone(),
        RaftRouter::new(peer_tx, store_tx),
        Box::new(MockTransport::new()),
        1,
        Duration::ZERO,
        0,
        false,
        progress.clone(),
        fair,
    );
    for (number, barrier) in [(1, barrier_first), (2, !barrier_first)] {
        tx.send(Some(io_ready(
            &engine,
            fair,
            number,
            Some(data_entry(prefix + number)),
            barrier,
        )))
        .unwrap();
    }
    tx.send(None).unwrap();
    let handle = std::thread::spawn(move || {
        worker.run();
        worker.batch_seq
    });
    let start = StdInstant::now();
    while engine.waiting_wal_writers() != original.len() {
        assert!(
            start.elapsed() < timeout && !handle.is_finished(),
            "writers did not wait for WAL reuse"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(progress.load(Ordering::Relaxed), 0);
    peer_rx.try_recv().unwrap_err();
    assert_eq!(engine.dependent_version(100, 200), Some(7));
    assert_eq!(first_slots(), original);
    if crash {
        // Exit only a child process, with the writer lock held and no Drop.
        std::process::exit(EXIT_WHILE_WAITING);
    }
    release.send(()).unwrap();
    assert_eq!(handle.join().unwrap(), 2);
    assert!(!engine.has_dependents(100));
    assert!(progress.load(Ordering::Relaxed) > 0);
    for number in 1..=2 {
        let (region, msg) = peer_rx.try_recv().unwrap();
        let PeerMsg::Persisted(ready) = *msg else {
            panic!("unexpected completion")
        };
        assert_eq!(
            (region, ready.peer_id, ready.ready_number),
            (100, 10, number)
        );
    }
    peer_rx.try_recv().unwrap_err();
    engine.stop_worker(false);
    engine.close_writer();
    // The slower copy may still be in its throttle sleep when IO completes.
    assert_eq!(engine.waiting_wal_writers(), 0);
}

#[test]
fn test_wal_ring_wait_preserves_prefix_and_defers_completion() {
    use std::{env, process::Command};

    if let Some(path) = env::var_os(RING_CHILD) {
        let flag = |name| env::var(name).unwrap() == "true";
        exercise_wal_ring(
            Path::new(&path),
            flag("RING_FAIR"),
            flag("RING_DOUBLE"),
            flag("RING_BARRIER_FIRST"),
            true,
        );
        unreachable!();
    }
    let name = concat!(
        module_path!(),
        "::test_wal_ring_wait_preserves_prefix_and_defers_completion"
    )
    .split_once("::")
    .unwrap()
    .1;
    for double in [false, true] {
        for fair in [false, true] {
            for barrier_first in [false, true] {
                for crash in [false, true] {
                    let dir = tempfile::tempdir().unwrap();
                    if crash {
                        let status = Command::new(env::current_exe().unwrap())
                            .args(["--exact", name, "--nocapture"])
                            .env(RING_CHILD, dir.path())
                            .env("RING_FAIR", fair.to_string())
                            .env("RING_DOUBLE", double.to_string())
                            .env("RING_BARRIER_FIRST", barrier_first.to_string())
                            .status()
                            .unwrap();
                        assert_eq!(status.code(), Some(EXIT_WHILE_WAITING));
                    } else {
                        exercise_wal_ring(dir.path(), fair, double, barrier_first, false);
                    }
                    let cfg = wal_layout(dir.path(), double, true);
                    let reopened =
                        RfEngine::open(&dir.path().join("data"), &cfg, None, None).unwrap();
                    let prefix = 2 * cfg.epoch_rotate_len as u64;
                    for index in 1..=prefix {
                        assert_eq!(reopened.get_raft_entry(10, index), Some(predecessor(index)));
                    }
                    for index in [prefix + 1, prefix + 2] {
                        assert_eq!(
                            reopened.get_raft_entry(10, index),
                            (!crash).then(|| data_entry(index))
                        );
                    }
                    assert_eq!(
                        reopened.get_state(20, b"fence").as_deref(),
                        (!crash).then_some(&b"persisted"[..])
                    );
                }
            }
        }
    }
}
