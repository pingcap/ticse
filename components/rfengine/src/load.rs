// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use std::{collections::VecDeque, path::Path, sync::atomic::Ordering};

use tikv_util::{info, warn};

use crate::{
    manifest::{Manifest, PeerFile},
    service_worker::ServiceTask,
    *,
};

impl RfEngineCore {
    pub(crate) fn load(&mut self, manifest: &Manifest) -> Result<u64> {
        let timer = tikv_util::time::Instant::now_coarse();
        let mut current_epoch = manifest.epoch_id + 1;
        while wal_exists(self.wal_dir(), current_epoch + 1) {
            current_epoch += 1;
        }
        self.current_epoch_id.store(current_epoch, Ordering::SeqCst);
        // NOTE: we do not load peer rlogs file into memory here anymore since
        // raft log read them from disk on demand.
        for (&peer_id, peer_meta) in &manifest.peers {
            info!(
                "load peer {}, truncated_idex: {}, files: {:?}",
                peer_id, peer_meta.truncated_idx, peer_meta.files
            );
            let peer_ref = self.get_or_init_peer_data(peer_id, peer_meta.region_id);
            let mut peer_data = peer_ref.write().unwrap();
            peer_data.meta.merge(peer_meta, false);
        }
        let mut epoch_id = manifest.epoch_id + 1;
        let mut wal_offset = 0;
        let mut async_offset = 0;
        if wal_exists(self.wal_dir(), epoch_id) {
            (wal_offset, async_offset) = self.load_wal_file(epoch_id, true)?;
        }
        while epoch_id < current_epoch {
            // `compact_wb` only gets set and starts collecting write batches after a WAL
            // rotation is triggered by new foreground writes; it remains uninitialized when
            // loading existing WALs on startup.
            self.task_sender
                .send(ServiceTask::Rotate {
                    epoch_id,
                    cache_wb_for_compact: false,
                    require_snapshot: false,
                })
                .unwrap();
            epoch_id += 1;
            let (offset, _) = self.load_wal_file(epoch_id, false)?;
            wal_offset = offset;
        }
        info!("rfengine loads peers and wal finished"; "duration" => ?timer.saturating_elapsed(), "peers" => manifest.peers.len());
        let mut writer = self.writer.lock().unwrap();
        writer.open_file(epoch_id, wal_offset)?;
        Ok(async_offset)
    }

    pub(crate) fn load_wal_file(&mut self, epoch_id: u32, load_async: bool) -> Result<(u64, u64)> {
        info!("load wal {}", epoch_id);
        let mut async_batch_cnt = 0;
        let mut async_offset = 0;
        if self.is_async_wal_enabled() && load_async {
            let mut async_it = WalIterator::new(&self.dir, epoch_id)?;
            let result = async_it.iterate_batch(|_, _| {
                async_batch_cnt += 1;
            });
            match result {
                Ok(_) => {
                    async_offset = async_it.offset;
                }
                Err(Error::Corruption { msg, offset, .. }) => {
                    warn!(
                        "async wal corrupted at epoch: {}, offset: {}, msg: {}, try to truncate it to offset {}",
                        epoch_id, offset, msg, offset
                    );
                    // If the async wal file is corrupted, just ignored the data after the offset,
                    // and the remaining data will be recovered from sync wal later.
                    async_offset = offset;
                }
                Err(e) => return Err(e),
            }
        }
        let mut sync_batch_idx = 0;
        let mut it = WalIterator::new(self.wal_dir(), epoch_id)?;
        it.iterate_batch_with_corruption_truncation(self.wal_dir(), |data, _| {
            sync_batch_idx += 1;
            let mut wb = if self.is_async_wal_enabled() && sync_batch_idx > async_batch_cnt {
                Some(WriteBatch::new())
            } else {
                None
            };
            iterate_peer_batch(data, |peer_batch| {
                let peer_ref =
                    self.get_or_init_peer_data(peer_batch.peer_id, peer_batch.meta.region_id);
                let mut peer_data = peer_ref.write().unwrap();
                let _ = peer_data.apply(&peer_batch);
                if let Some(wb) = &mut wb {
                    wb.peers.insert(peer_batch.peer_id, peer_batch);
                }
            });
            if let Some(wb) = wb {
                let _ = self.task_sender.send(ServiceTask::Write {
                    wb: wb.into_vector().into(),
                });
            }
        })?;

        info!("load wal done, it.offset {}", it.offset);
        Ok((it.offset, async_offset))
    }

    // `replay_wal_file` replay a wal chunk data to rfengine. It's used for
    // lightweight restoration to recover a `BackupCluster` from an previous
    // snapshot.
    pub fn replay_wal_file(
        &self,
        reader: Box<dyn std::io::Read>,
        epoch_id: u32,
        end_offset: u64, // u64::MAX means replay all the chunk
        full_restore: bool,
    ) -> Result<()> {
        let mut it = WalIterator::new_from_reader(reader, epoch_id, 0);
        it.iterate_batch(|data, offset| {
            // `offset` is the data read position after `data` be read.
            if offset > end_offset {
                return;
            }
            let mut wb = WriteBatch::new();
            iterate_peer_batch(data, |peer_batch| {
                wb.peers.insert(peer_batch.peer_id, peer_batch);
            });
            if full_restore {
                self.write(wb).unwrap();
            } else {
                // In scene of restore keyspace, we don't persist WAL to avoid unnecessary I/O,
                // as the rfengine is only used temporarily during the restoration process.
                self.apply(&mut wb);
            }
        })?;
        Ok(())
    }

    #[allow(dead_code)]
    pub(crate) fn load_raft_log_file(
        &mut self,
        peer_id: u64,
        region_id: u64,
        first: u64,
        last: u64,
    ) -> Result<()> {
        let peer_data_ref = self.get_or_init_peer_data(peer_id, region_id);
        let mut peer_data = peer_data_ref.write().unwrap();
        let logs = fetch_entries_from_rlog(
            &self.dir,
            peer_id,
            first,
            last,
            first.max(peer_data.truncated_idx + 1),
            last,
        )?;
        for log in logs {
            peer_data.raft_logs.append(log);
        }
        Ok(())
    }
}

pub(crate) fn wal_exists(dir: &Path, epoch_id: u32) -> bool {
    check_wal_header(dir, epoch_id).is_ok()
}

pub(crate) fn is_last_wal(dir: &Path, epoch_id: u32) -> bool {
    wal_exists(dir, epoch_id) && !wal_exists(dir, epoch_id + 1)
}

/// Given a list of rlog files and an offload epoch, return an iterator over
/// rlog files that should be loaded into memory during startup.
///
/// The input rlog files are assumed to be sorted by epoch. Normally, only files
/// with an epoch greater than `offload_epoch` should be loaded. For backward
/// compatibility, files without an epoch should also be loaded, unless they
/// appear before a file that is definitively offloadable (i.e., with `epoch_id
/// > 0 && epoch_id <= offload_epoch`).
#[allow(dead_code)]
pub(crate) fn rlog_files_to_load(
    rlog_files: &VecDeque<PeerFile>,
    offload_epoch: u32,
) -> impl Iterator<Item = &'_ PeerFile> {
    // The first file to load is the one right after the last offloadable file.
    let first_load_idx = rlog_files
        .iter()
        .rposition(|f| f.epoch_id > 0 && f.epoch_id <= offload_epoch)
        .map(|idx| idx + 1)
        .unwrap_or(0);
    rlog_files.iter().enumerate().filter_map(move |(idx, f)| {
        if idx < first_load_idx {
            assert!(
                f.epoch_id <= offload_epoch,
                "rlog file to offload has epoch {} > offload_epoch {}, idx: {}, rlog_files: {:?}",
                f.epoch_id,
                offload_epoch,
                idx,
                rlog_files,
            );
            None // skip, offloaded
        } else {
            assert!(
                f.epoch_id == 0 || f.epoch_id > offload_epoch,
                "rlog file to load has epoch {} <= offload_epoch {}, idx: {}, rlog_files: {:?}",
                f.epoch_id,
                offload_epoch,
                idx,
                rlog_files,
            );
            Some(f) // yield for loading
        }
    })
}

#[cfg(test)]
mod tests {

    use std::{
        fs::{self, OpenOptions},
        io::Read,
        os::unix::fs::FileExt,
        path::Path,
        sync::atomic::Ordering,
        time::Duration,
    };

    use bytes::Buf;
    use protobuf::Message;

    use super::{config::Config, *};
    use crate::test_util::{init_logger, make_log_data, make_state_kv, prepare_rfengine, try_wait};

    #[test]
    fn test_load_async_corruption() {
        init_logger();
        let tmp_dir = tempfile::tempdir().unwrap();
        let wal_size = 128 * 1024_usize;
        let dir_path = tmp_dir.path();
        let sync_wal_path = dir_path.join("wal-sync");
        let mut cfg = Config::new(wal_size);
        cfg.wal_sync_dir = sync_wal_path.to_str().unwrap().to_owned();

        let engine = RfEngine::open(dir_path, &cfg, None, None).unwrap();
        prepare_rfengine(&engine);
        engine.stop_worker(true);

        let writer = engine.writer.lock().unwrap();
        let current_epoch = writer.get_epoch_id();

        let mut it = WalIterator::new(dir_path, current_epoch).unwrap();
        it.iterate_batch(|_, _| {
            // Do nothing.
        })
        .unwrap();

        // Write some corrupted data to the last page of the async wal file.
        let filename = wal_file_name(dir_path, current_epoch);
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(filename)
            .unwrap();
        let write_offset = it.offset - 4096 + BATCH_HEADER_SIZE as u64;

        info!("write corrupted data to async wal offset: {}", write_offset);
        file.write_all_at(&[0u8; 10], write_offset).unwrap();
        file.sync_all().unwrap();
        drop(file);

        // RfEngine should be able to recover from the corrupted async wal file.
        let engine = RfEngine::open(dir_path, &cfg, None, None).unwrap();
        assert_eq!(engine.peers.len(), 10);
        check_async_wal(&engine, current_epoch, 0, it.offset, Duration::from_secs(5));
    }

    #[test]
    fn test_load_sync_corruption() {
        init_logger();
        let tmp_dir = tempfile::tempdir().unwrap();
        let wal_size = 128 * 1024_usize;
        let dir_path = tmp_dir.path();
        let sync_wal_path = dir_path.join("wal-sync");
        let mut cfg = Config::new(wal_size);
        cfg.wal_sync_dir = sync_wal_path.to_str().unwrap().to_owned();

        let engine = RfEngine::open(dir_path, &cfg, None, None).unwrap();
        prepare_rfengine(&engine);
        engine.stop_worker(true);

        let writer = engine.writer.lock().unwrap();
        let current_epoch = writer.get_epoch_id();

        let mut async_it = WalIterator::new(dir_path, current_epoch).unwrap();
        async_it
            .iterate_batch(|_, _| {
                // Do nothing.
            })
            .unwrap();

        let offset = async_it.offset;
        // Truncate the last write batch of async wal file.
        let filename = wal_file_name(dir_path, current_epoch);
        let file = OpenOptions::new().write(true).open(filename).unwrap();
        info!("truncate async wal to offset: {}", offset - 4096);
        file.write_all_at(&[0u8; BATCH_HEADER_SIZE], offset - 4096)
            .unwrap();
        file.sync_all().unwrap();
        drop(file);

        let filename = wal_file_name(&sync_wal_path, current_epoch);
        let mut sync_it = WalIterator::new(&sync_wal_path, current_epoch).unwrap();
        sync_it
            .iterate_batch(|_, _| {
                // Do nothing.
            })
            .unwrap();

        // Write corrupted data to the last write batch of sync wal file.
        let file = OpenOptions::new().write(true).open(filename).unwrap();
        let write_offset = sync_it.offset - 4096 + BATCH_HEADER_SIZE as u64;
        info!(
            "write corrupted data to sync wal offset: {} at epoch: {}",
            write_offset, current_epoch
        );
        file.write_all_at(&[0u8; 10], write_offset).unwrap();
        file.sync_all().unwrap();
        drop(file);

        // Backup MANIFEST to rollback later.
        let manifest_filename = dir_path.join("MANIFEST");
        let manifest_filename_bak = dir_path.join("MANIFEST.bak");
        fs::copy(&manifest_filename, &manifest_filename_bak).unwrap();

        // RfEngine should be able to recover from the last corrupted sync wal file.
        let engine = RfEngine::open(dir_path, &cfg, None, None).unwrap();
        assert_eq!(engine.peers.len(), 10);

        let mut sync_it = WalIterator::new(&sync_wal_path, current_epoch).unwrap();
        sync_it.iterate_batch(|_, _| {}).unwrap();
        check_async_wal(
            &engine,
            current_epoch,
            0,
            sync_it.offset,
            Duration::from_secs(5),
        );

        // Write some more data to rotate the wal file.
        for idx in 1050..=1080 {
            let mut wb = WriteBatch::new();
            for peer_id in 1..=10_u64 {
                let region_id = peer_id + 1;
                wb.append_raft_log(peer_id, region_id, &make_log_data(idx, 128));
                let (key, val) = make_state_kv(1, idx);
                wb.set_state(peer_id, region_id, key.chunk(), val.chunk());
            }
            engine.write(wb).unwrap();
        }
        engine.stop_worker(false);
        drop(engine);

        // Rollback MANIFEST to the previous backup one.
        fs::copy(&manifest_filename_bak, &manifest_filename).unwrap();
        let engine = RfEngine::open(dir_path, &cfg, None, None).unwrap();
        let compacted_epoch = engine.compacted_epoch.load(Ordering::Relaxed);
        let current_epoch = {
            let writer = engine.writer.lock().unwrap();
            writer.get_epoch_id()
        };
        engine.stop_worker(false);
        drop(engine);

        info!(
            "compacted_epoch: {}, current_epoch: {}",
            compacted_epoch, current_epoch
        );
        assert!(compacted_epoch + 1 < current_epoch);

        // Write corrupted data to `current_epoch - 1` wal file.
        let filename = wal_file_name(&sync_wal_path, current_epoch - 1);
        let mut sync_it = WalIterator::new(&sync_wal_path, current_epoch - 1).unwrap();
        sync_it.iterate_batch(|_, _| {}).unwrap();
        let file = OpenOptions::new().write(true).open(filename).unwrap();
        let write_offset = sync_it.offset - 4096 + BATCH_HEADER_SIZE as u64;
        info!(
            "write corrupted data to sync wal offset: {} at epoch: {}",
            write_offset,
            current_epoch - 1
        );
        file.write_all_at(&[0u8; 10], write_offset).unwrap();
        file.sync_all().unwrap();
        drop(file);

        // Rollback MANIFEST to the previous backup one.
        fs::copy(&manifest_filename_bak, &manifest_filename).unwrap();
        // RfEngine can not recover from the corrupted wal file in previous epoch.
        assert!(RfEngine::open(dir_path, &cfg, None, None).is_err());
    }

    fn check_async_wal(
        engine: &RfEngine,
        epoch: u32,
        start_off: u64,
        end_off: u64,
        timeout: Duration,
    ) {
        let ok = try_wait(
            || {
                let (cb, fut) = tikv_util::future::paired_future_callback();
                engine.dump_wal_chunk(epoch, start_off, end_off, cb);
                let chunks = match futures::executor::block_on(fut).unwrap() {
                    Ok((chunks, _)) => chunks,
                    Err(e) => {
                        info!("dump wal chunk failed: {:?}", e);
                        return false;
                    }
                };
                let mut async_it = WalIterator::new_from_chunks(chunks, epoch, 0);
                if let Err(e) = async_it.iterate_batch(|_, _| {
                    // Do nothing but verify checksum.
                }) {
                    // When async WAL has not catch up yet, it will meet the corrupted data again.
                    info!("iterate batch failed: {:?}", e);
                    return false;
                }
                async_it.offset == end_off
            },
            timeout.as_secs() as usize,
        );
        assert!(ok, "check async WAL failed");
    }

    #[test]
    fn test_stale_manifest_restart_rewrites_newer_wal_and_temporarily_loses_probe_log() {
        init_logger();
        let tmp_dir = tempfile::tempdir().unwrap();
        let wal_size = 32 * 1024_usize;
        let dir_path = tmp_dir.path();
        let sync_wal_path = dir_path.join("wal-sync");
        let manifest_path = dir_path.join("MANIFEST");
        let stale_manifest_path = dir_path.join("MANIFEST.stale");
        let good_manifest_path = dir_path.join("MANIFEST.good");
        let mut cfg = Config::new(wal_size);
        cfg.wal_sync_dir = sync_wal_path.to_str().unwrap().to_owned();

        let engine = RfEngine::open(dir_path, &cfg, None, None).unwrap();
        prepare_rfengine(&engine);

        fs::copy(&manifest_path, &stale_manifest_path).unwrap();
        let stale_manifest_epoch = read_manifest_epoch(&stale_manifest_path);
        let skipped_epoch = stale_manifest_epoch + 1;

        let mut setup_done = false;
        let mut last_written_idx = 1050;
        for idx in 1051..=4000 {
            let mut wb = WriteBatch::new();
            for peer_id in 1..=10_u64 {
                let region_id = peer_id + 1;
                wb.append_raft_log(peer_id, region_id, &make_log_data(idx, 128));
                let (key, val) = make_state_kv(1, idx);
                wb.set_state(peer_id, region_id, key.chunk(), val.chunk());
            }
            engine.write(wb).unwrap();
            last_written_idx = idx;
            if !wal_exists(&sync_wal_path, skipped_epoch)
                && !wal_exists(&sync_wal_path, skipped_epoch + 1)
                && read_wal_slot_epoch(&sync_wal_path, skipped_epoch)
                    .map(|epoch| epoch > skipped_epoch)
                    .unwrap_or(false)
            {
                setup_done = true;
                break;
            }
        }
        assert!(
            setup_done,
            "setup failed: stale manifest epoch {} never advanced far enough, last_written_idx {}",
            stale_manifest_epoch, last_written_idx
        );

        engine.stop_worker(false);
        drop(engine);
        fs::copy(&manifest_path, &good_manifest_path).unwrap();

        let overwritten_epoch = read_wal_slot_epoch(&sync_wal_path, skipped_epoch).unwrap();
        assert!(
            overwritten_epoch > skipped_epoch,
            "expected WAL slot {} to be occupied by a newer epoch, got {}",
            skipped_epoch,
            overwritten_epoch
        );
        info!(
            "stale manifest rollback setup: stale_manifest_epoch {}, skipped_epoch {}, overwritten_epoch {}, last_written_idx {}",
            stale_manifest_epoch, skipped_epoch, overwritten_epoch, last_written_idx
        );
        assert!(
            !wal_exists(&sync_wal_path, skipped_epoch + 1),
            "load scan would keep advancing if epoch {} still looked present",
            skipped_epoch + 1
        );

        let probe_index = read_peer_last_log_index(&sync_wal_path, overwritten_epoch, 1).unwrap();
        let mut verify_cfg = cfg.clone();
        verify_cfg.cli_mode = true;

        let engine_before_bad_restart = RfEngine::open(dir_path, &verify_cfg, None, None).unwrap();
        assert!(
            engine_before_bad_restart
                .get_raft_entry(1, probe_index)
                .is_some(),
            "probe log index {} in overwritten epoch {} should be readable before bad restart",
            probe_index,
            overwritten_epoch
        );
        drop(engine_before_bad_restart);

        fs::copy(&stale_manifest_path, &manifest_path).unwrap();
        let bad_engine = RfEngine::open(dir_path, &cfg, None, None).unwrap();
        let bad_epoch = {
            let writer = bad_engine.writer.lock().unwrap();
            writer.get_epoch_id()
        };
        assert_eq!(bad_epoch, skipped_epoch);
        assert!(
            bad_engine.get_raft_entry(1, probe_index).is_none(),
            "stale-manifest restart should lose probe log {} from overwritten epoch {}",
            probe_index,
            overwritten_epoch
        );

        assert_eq!(
            read_wal_slot_epoch(&sync_wal_path, skipped_epoch),
            Some(skipped_epoch),
            "bad restart should rewrite the newer WAL slot header back to stale epoch {}",
            skipped_epoch
        );
        let mut overwritten_it = WalIterator::new(&sync_wal_path, overwritten_epoch).unwrap();
        assert!(
            overwritten_it.iterate_batch(|_, _| {}).is_err(),
            "overwritten newer WAL epoch {} should become unreadable after bad restart",
            overwritten_epoch
        );

        drop(bad_engine);

        fs::copy(&good_manifest_path, &manifest_path).unwrap();
        let engine_after_manifest_restore = RfEngine::open(dir_path, &verify_cfg, None, None)
            .expect("restoring the good manifest should make the probe log readable again");
        assert!(
            engine_after_manifest_restore
                .get_raft_entry(1, probe_index)
                .is_some(),
            "restoring the good manifest should recover probe log {}",
            probe_index
        );
    }

    fn read_manifest_epoch(path: &Path) -> u32 {
        let file_data = fs::read(path).unwrap();
        let mut file_data = file_data.as_slice();
        let mut epoch = 0;
        while file_data.len() > 8 {
            let _checksum = file_data.get_u32_le();
            let length = file_data.get_u32_le() as usize;
            if file_data.len() < length {
                break;
            }
            let change_set_data = &file_data[..length];
            let mut change_set = rfenginepb::ChangeSet::new();
            change_set.merge_from_bytes(change_set_data).unwrap();
            epoch = change_set.epoch_id;
            file_data = &file_data[length..];
        }
        epoch
    }

    fn read_wal_slot_epoch(wal_dir: &Path, epoch_id: u32) -> Option<u32> {
        let wal_path = wal_file_name(wal_dir, epoch_id);
        read_wal_header_epoch(&wal_path)
    }

    fn read_wal_header_epoch(path: &Path) -> Option<u32> {
        let mut header = vec![0; WalHeader::len()];
        let mut file = fs::File::open(path).ok()?;
        file.read_exact(&mut header).ok()?;
        let mut header = header.as_slice();
        let _magic = header.get_u64_le();
        let _version = header.get_u64_le();
        Some(header.get_u32_le())
    }

    fn read_peer_last_log_index(wal_dir: &Path, epoch_id: u32, peer_id: u64) -> Option<u64> {
        let mut last_log_index = None;
        let mut it = WalIterator::new(wal_dir, epoch_id).ok()?;
        it.iterate_write_batch(|wb| {
            wb.read_peer_logs(peer_id, |logs| {
                if let Some(log) = logs.back() {
                    last_log_index = Some(log.index);
                }
            });
        })
        .ok()?;
        last_log_index
    }

    #[test]
    fn test_rlog_files_to_load() {
        let files = VecDeque::from(vec![
            PeerFile::new(0, 1, 9, 0),
            PeerFile::new(2, 10, 19, 0),
            PeerFile::new(0, 20, 29, 0),
            PeerFile::new(4, 30, 39, 0),
            PeerFile::new(5, 40, 50, 0),
        ]);

        let test_cases: &[(u32, &[u64])] = &[
            (0, &[1, 10, 20, 30, 40]),
            (1, &[1, 10, 20, 30, 40]),
            (2, &[20, 30, 40]),
            (3, &[20, 30, 40]),
            (4, &[40]),
            (5, &[]),
        ];

        for &(offload_epoch, expected_first_indexes) in test_cases {
            let actual_first_indexes: Vec<u64> = rlog_files_to_load(&files, offload_epoch)
                .map(|f| f.first_index)
                .collect();
            assert_eq!(
                actual_first_indexes, expected_first_indexes,
                "offload_epoch {}: unexpected start indices",
                offload_epoch
            );
        }
    }
}
