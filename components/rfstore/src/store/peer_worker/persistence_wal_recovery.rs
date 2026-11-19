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
