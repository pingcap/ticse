// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{
    collections::VecDeque,
    fs::File,
    io::{BufReader, ErrorKind, Read},
    path::Path,
    sync::{Arc, atomic::Ordering},
};

use bytes::Bytes;
use tikv_util::{debug, info, warn};

use crate::{
    manifest::{Manifest, PeerFile},
    service_worker::ServiceTask,
    write_batch::PeerBatch,
    *,
};

impl RfEngineCore {
    pub(crate) fn load(
        &mut self,
        manifest: &Manifest,
    ) -> Result<Option<(u32, u64)> /* async_epoch_offset */> {
        let timer = tikv_util::time::Instant::now_coarse();
        let first_wal_epoch = manifest.epoch_id + 1;
        let sync_epoch =
            Self::get_last_wal_epoch(self.wal_dir(), first_wal_epoch, self.epoch_rotate_len);
        self.current_epoch_id.store(sync_epoch, Ordering::SeqCst);
        // NOTE: peer rlog files are no longer eagerly loaded into memory during
        // startup. Raft log fetch reads offloaded files on demand.
        for (&peer_id, peer_meta) in &manifest.peers {
            debug!(
                "load peer {}, truncated_idx: {}, files: {:?}",
                peer_id, peer_meta.truncated_idx, peer_meta.files
            );
            let guard = self.peers.peers.guard();
            let peer_ref = self.get_or_init_peer_data(
                peer_id,
                peer_meta.region_id,
                peer_meta.keyspace_id,
                &guard,
            );
            let mut peer_data = peer_ref.write().unwrap();
            peer_data.meta.merge(peer_meta, false);
        }
        let async_epoch = if self.is_async_wal_enabled() {
            Some(Self::get_last_wal_epoch(
                &self.dir,
                first_wal_epoch,
                self.epoch_rotate_len,
            ))
        } else {
            None
        };
        let mut sync_wal_offset = 0;
        let mut async_wal_offset = None;
        for epoch in first_wal_epoch..=sync_epoch {
            let send_rotate = epoch > first_wal_epoch;
            let send_write = async_epoch.is_some_and(|async_epoch| epoch >= async_epoch);
            let is_async_epoch = async_epoch == Some(epoch);
            let is_sync_epoch = epoch == sync_epoch;
            if send_rotate {
                self.try_send_task(ServiceTask::Rotate {
                    epoch_id: epoch - 1,
                    cache_wb_for_compact: false,
                    require_snapshot: false,
                });
            }
            let (sync_offset, async_offset) =
                self.load_wal_file(epoch, is_async_epoch, send_write)?;
            if is_sync_epoch {
                sync_wal_offset = sync_offset;
            }
            if is_async_epoch {
                async_wal_offset = Some(async_offset);
            }
        }
        info!("rfengine loads peers and wal finished"; "duration" => ?timer.saturating_elapsed(), "peers" => manifest.peers.len());
        let mut writer = self.writer.lock().unwrap();
        writer.open_file(sync_epoch, sync_wal_offset)?;
        Ok(async_epoch.zip(async_wal_offset))
    }

    fn get_last_wal_epoch(dir: &Path, since_epoch: u32, epoch_rotate_len: usize) -> u32 {
        let mut epoch = since_epoch;
        while wal_exists(dir, epoch + 1, epoch_rotate_len) {
            epoch += 1;
        }
        epoch
    }

    pub(crate) fn load_wal_file(
        &mut self,
        epoch_id: u32,
        load_async: bool,
        send_write: bool,
    ) -> Result<(u64 /* sync_offset */, u64 /* async_offset */)> {
        info!("load wal {}", epoch_id);
        let mut async_batch_cnt = 0;
        let mut async_offset = 0;
        if self.is_async_wal_enabled() && load_async {
            let mut async_it = WalIterator::new(&self.dir, epoch_id, self.epoch_rotate_len)?;
            let async_res = async_it.iterate_batch(|_, _| {
                async_batch_cnt += 1;
            });
            match async_res {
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
        let mut it = WalIterator::new(self.wal_dir(), epoch_id, self.epoch_rotate_len)?;
        it.iterate_batch_with_corruption_truncation(
            self.wal_dir(),
            self.epoch_rotate_len,
            |data, _| {
                sync_batch_idx += 1;
                let mut wb = if self.is_async_wal_enabled()
                    && sync_batch_idx > async_batch_cnt
                    && send_write
                {
                    Some(WriteBatch::new())
                } else {
                    None
                };
                iterate_peer_batch(data, |peer_batch| {
                    let guard = self.peers.peers.guard();
                    let peer_ref = self.get_or_init_peer_data(
                        peer_batch.peer_id,
                        peer_batch.meta.region_id,
                        peer_batch.keyspace_id,
                        &guard,
                    );
                    let mut peer_data = peer_ref.write().unwrap();
                    let _ = peer_data.apply(&peer_batch);
                    if let Some(wb) = &mut wb {
                        wb.peers.insert(peer_batch.peer_id, peer_batch);
                    }
                });
                if let Some(wb) = wb {
                    let wb_vec = Arc::new(wb.into_vector());
                    self.try_send_task(ServiceTask::Write { wb: wb_vec });
                }
            },
        )?;

        info!(
            "load wal done, it.offset {}, async_offset {}",
            it.offset, async_offset
        );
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
                self.apply(&wb);
            }
        })?;
        Ok(())
    }

    #[allow(dead_code)]
    pub(crate) fn load_raft_log_file(
        &mut self,
        peer_id: u64,
        region_id: u64,
        keyspace_id: u32,
        first: u64,
        last: u64,
    ) -> Result<()> {
        let guard = self.peers.peers.guard();
        let peer_data_ref = self.get_or_init_peer_data(peer_id, region_id, keyspace_id, &guard);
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
            peer_data.raft_logs.append(peer_id, log);
        }
        Ok(())
    }
}

pub(crate) fn wal_exists(dir: &Path, epoch_id: u32, epoch_rotate_len: usize) -> bool {
    check_wal_header(dir, epoch_id, epoch_rotate_len).is_ok()
}

pub(crate) fn is_last_wal(dir: &Path, epoch_id: u32, epoch_rotate_len: usize) -> bool {
    wal_exists(dir, epoch_id, epoch_rotate_len) && !wal_exists(dir, epoch_id + 1, epoch_rotate_len)
}

/// Checks that the WAL directories hold the raft logs of one store, for tools
/// that take the directories from an operator.
///
/// WAL files do not name their store. But the writers of a store write the same
/// batches to every directory, so two directories of a store have the same
/// batches in the epochs that both have. `RfEngine::open` does not check this:
/// it takes the newest epochs and copies them over the files in the other
/// directories.
///
/// Must be called before the engine is opened. It changes no file.
pub fn check_wal_dirs_of_one_store(
    dir: &Path,
    wal_sync_dir: Option<&Path>,
    wal_secondary_dir: Option<&Path>,
    epoch_rotate_len: usize,
) -> Result<()> {
    let dirs: Vec<&Path> = [Some(dir), wal_sync_dir, wal_secondary_dir]
        .iter()
        .flatten()
        .copied()
        .collect();
    check_wal_versions(&dirs, epoch_rotate_len)?;
    for (i, wal_dir) in dirs.iter().enumerate() {
        for other in &dirs[..i] {
            if wal_dir.canonicalize()? == other.canonicalize()? {
                return Err(Error::Open(format!(
                    "{} and {} are the same directory",
                    other.display(),
                    wal_dir.display(),
                )));
            }
        }
    }

    let mut has_batch = vec![false; dirs.len()];
    // Whether the directory has a batch in common with one before it.
    let mut shared = vec![false; dirs.len()];
    for idx in 0..epoch_rotate_len {
        // All directories are read side by side, so each file is read once, and
        // only as long as another directory has the same epoch and more batches.
        let mut wals = dirs
            .iter()
            .map(|dir| WalBatches::open(dir, idx, epoch_rotate_len))
            .collect::<Result<Vec<_>>>()?;
        while wals.iter().any(|wal| wal.iter.is_some()) {
            let offsets: Vec<u64> = wals.iter().map(|wal| wal.offset()).collect();
            let batches = wals
                .iter_mut()
                .map(|wal| wal.next())
                .collect::<Result<Vec<_>>>()?;
            let epochs: Vec<Option<u32>> = wals
                .iter()
                .zip(&batches)
                .map(|(wal, batch)| batch.as_ref().map(|_| wal.epoch_id))
                .collect();
            for (i, batch) in batches.iter().enumerate() {
                let Some(batch) = batch else {
                    continue;
                };
                has_batch[i] = true;
                let Some(other) = epochs[..i].iter().position(|epoch| *epoch == epochs[i]) else {
                    if !epochs[i + 1..].contains(&epochs[i]) {
                        wals[i].iter = None;
                    }
                    continue;
                };
                if !is_same_batch(batch, batches[other].as_ref().unwrap()) {
                    return Err(Error::Open(format!(
                        "{} and {} have different raft logs in {}.wal, epoch {}, offset {}: \
                         they do not belong to the same store",
                        dirs[other].display(),
                        dirs[i].display(),
                        idx,
                        wals[i].epoch_id,
                        offsets[i],
                    )));
                }
                shared[i] = true;
            }
        }
    }
    for i in 1..dirs.len() {
        if !shared[i] && has_batch[..=i].contains(&true) {
            return Err(Error::Open(format!(
                "{} has no raft logs in common with the store in {}, \
                 so it cannot be confirmed that it belongs to this store",
                dirs[i].display(),
                dir.display(),
            )));
        }
    }
    Ok(())
}

/// The readable batches of a WAL file, up to the first that is not complete.
struct WalBatches {
    // 0 if the file has no epoch.
    epoch_id: u32,
    iter: Option<WalIterator<BufReader<File>>>,
}

impl WalBatches {
    fn open(dir: &Path, idx: usize, epoch_rotate_len: usize) -> Result<Self> {
        let none = Self {
            epoch_id: 0,
            iter: None,
        };
        let mut buf = vec![0u8; WalHeader::len()];
        let mut file = match File::open(wal_file_path(dir, idx)) {
            Ok(file) => file,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(none),
            Err(e) => return Err(e.into()),
        };
        match file.read_exact(&mut buf) {
            Ok(()) => {}
            Err(e) if e.kind() == ErrorKind::UnexpectedEof => return Ok(none),
            Err(e) => return Err(e.into()),
        }
        let Ok(WalHeader { epoch_id, .. }) = WalHeader::decode(&buf) else {
            return Ok(none);
        };
        if epoch_id as usize % epoch_rotate_len != idx {
            return Ok(none);
        }
        let offset = WalHeader::len() as u64;
        let iter = WalIterator::new_from_reader(BufReader::new(file), epoch_id, offset);
        Ok(Self {
            epoch_id,
            iter: Some(iter),
        })
    }

    fn offset(&self) -> u64 {
        self.iter.as_ref().map_or(0, |iter| iter.offset)
    }

    fn next(&mut self) -> Result<Option<Bytes>> {
        let Some(iter) = &mut self.iter else {
            return Ok(None);
        };
        match iter.read_batch() {
            Ok(batch) if !batch.is_empty() => Ok(Some(batch)),
            // The end, or a batch that was not written completely.
            Ok(_) | Err(Error::Eof) | Err(Error::Corruption { .. }) => {
                self.iter = None;
                Ok(None)
            }
            Err(e) => Err(e),
        }
    }
}

// The peers in a batch have no order: it changes when the async WAL is written
// again from the sync WAL.
fn is_same_batch(a: &Bytes, b: &Bytes) -> bool {
    fn peer_batches(mut batch: &[u8]) -> Vec<&[u8]> {
        let mut peers = vec![];
        while !batch.is_empty() {
            let (peer, rest) = batch.split_at(PeerBatch::decode(batch).encoded_len());
            peers.push(peer);
            batch = rest;
        }
        peers.sort_unstable();
        peers
    }
    a == b || (a.len() == b.len() && peer_batches(a) == peer_batches(b))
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
        os::unix::fs::FileExt,
        sync::atomic::Ordering,
        time::Duration,
    };

    use bytes::Buf;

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

        let mut it = WalIterator::new(dir_path, current_epoch, cfg.epoch_rotate_len).unwrap();
        it.iterate_batch(|_, _| {
            // Do nothing.
        })
        .unwrap();

        // Write some corrupted data to the last page of the async wal file.
        let filename = wal_file_name(dir_path, current_epoch, cfg.epoch_rotate_len);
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
        assert_eq!(engine.peers.peers.len(), 10);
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

        let mut async_it = WalIterator::new(dir_path, current_epoch, cfg.epoch_rotate_len).unwrap();
        async_it
            .iterate_batch(|_, _| {
                // Do nothing.
            })
            .unwrap();

        let offset = async_it.offset;
        // Truncate the last write batch of async wal file.
        let filename = wal_file_name(dir_path, current_epoch, cfg.epoch_rotate_len);
        let file = OpenOptions::new().write(true).open(filename).unwrap();
        info!("truncate async wal to offset: {}", offset - 4096);
        file.write_all_at(&[0u8; BATCH_HEADER_SIZE], offset - 4096)
            .unwrap();
        file.sync_all().unwrap();
        drop(file);

        let filename = wal_file_name(&sync_wal_path, current_epoch, cfg.epoch_rotate_len);
        let mut sync_it =
            WalIterator::new(&sync_wal_path, current_epoch, cfg.epoch_rotate_len).unwrap();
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
        assert_eq!(engine.peers.peers.len(), 10);

        let mut sync_it =
            WalIterator::new(&sync_wal_path, current_epoch, cfg.epoch_rotate_len).unwrap();
        sync_it.iterate_batch(|_, _| {}).unwrap();
        check_async_wal(
            &engine,
            current_epoch,
            0,
            sync_it.offset,
            Duration::from_secs(5),
        );

        // Write some more data to rotate the wal file.
        for idx in 260..=290 {
            let mut wb = WriteBatch::new();
            for peer_id in 1..=10_u64 {
                let region_id = peer_id + 1;
                wb.append_raft_log(peer_id, region_id, 1, &make_log_data(idx, 128));
                let (key, val) = make_state_kv(1, idx);
                wb.set_state(peer_id, region_id, 1, key.chunk(), val.chunk());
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
        let filename = wal_file_name(&sync_wal_path, current_epoch - 1, cfg.epoch_rotate_len);
        let mut sync_it =
            WalIterator::new(&sync_wal_path, current_epoch - 1, cfg.epoch_rotate_len).unwrap();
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

    fn read_wal_files(dir: &Path, epoch_rotate_len: usize) -> Vec<Vec<u8>> {
        (0..epoch_rotate_len)
            .map(|idx| fs::read(wal_file_path(dir, idx)).unwrap())
            .collect()
    }

    fn set_wal_version(dir: &Path, epoch: u32, epoch_rotate_len: usize, version: u64) {
        let filename = wal_file_name(dir, epoch, epoch_rotate_len);
        let file = OpenOptions::new().write(true).open(filename).unwrap();
        file.write_all_at(&version.to_le_bytes(), 8).unwrap();
        file.sync_all().unwrap();
    }

    fn assert_open_refused(dir: &Path, cfg: &Config, refused_file: &Path) {
        match RfEngine::open(dir, cfg, None, None) {
            Err(Error::Open(msg)) => {
                assert!(msg.contains(refused_file.to_str().unwrap()), "{}", msg);
                assert!(msg.contains("format version 3"), "{}", msg);
            }
            Err(e) => panic!("unexpected error {:?}", e),
            Ok(_) => panic!("opened a WAL file of an unknown version"),
        }
    }

    // A downgrade: the files were written by a newer version of the server.
    #[test]
    fn test_refuse_newer_wal_version() {
        init_logger();
        let tmp_dir = tempfile::tempdir().unwrap();
        let dir_path = tmp_dir.path();
        let mut cfg = Config::new(128 * 1024);
        // Keep all data in the WAL files.
        cfg.disable_compaction = true;
        let rotate_len = cfg.epoch_rotate_len;

        let engine = RfEngine::open(dir_path, &cfg, None, None).unwrap();
        let mut idx = 0;
        while engine.writer.lock().unwrap().get_epoch_id() < 3 {
            idx += 1;
            let mut wb = WriteBatch::new();
            wb.append_raft_log(1, 2, 1, &make_log_data(idx, 128));
            engine.write(wb).unwrap();
        }
        drop(engine);
        let last_index = |engine: &RfEngine| engine.get_last_index(1);
        let files = read_wal_files(dir_path, rotate_len);

        // The first, a middle, and the newest epoch.
        for epoch in 1..=3 {
            set_wal_version(dir_path, epoch, rotate_len, 3);
            let before = read_wal_files(dir_path, rotate_len);
            assert_open_refused(dir_path, &cfg, &wal_file_name(dir_path, epoch, rotate_len));
            assert!(before == read_wal_files(dir_path, rotate_len));
            set_wal_version(dir_path, epoch, rotate_len, 2);
        }

        // Nothing is lost for a version that can read the files.
        assert!(files == read_wal_files(dir_path, rotate_len));
        let engine = RfEngine::open(dir_path, &cfg, None, None).unwrap();
        assert_eq!(last_index(&engine), Some(idx));
    }

    #[test]
    fn test_refuse_newer_wal_version_in_every_dir() {
        init_logger();
        let tmp_dir = tempfile::tempdir().unwrap();
        let dir_path = tmp_dir.path();
        let sync_path = dir_path.join("wal-sync");
        let secondary_path = dir_path.join("wal-secondary");
        let mut cfg = Config::new(128 * 1024);
        cfg.wal_sync_dir = sync_path.to_str().unwrap().to_owned();
        cfg.wal_secondary_dir = secondary_path.to_str().unwrap().to_owned();
        let rotate_len = cfg.epoch_rotate_len;

        let engine = RfEngine::open(dir_path, &cfg, None, None).unwrap();
        prepare_rfengine(&engine);
        engine.stop_worker(true);
        let epoch = engine.writer.lock().unwrap().get_epoch_id();
        drop(engine);

        for dir in [dir_path, &sync_path, &secondary_path] {
            set_wal_version(dir, epoch, rotate_len, 3);
            assert_open_refused(dir_path, &cfg, &wal_file_name(dir, epoch, rotate_len));
            set_wal_version(dir, epoch, rotate_len, 2);
        }
        RfEngine::open(dir_path, &cfg, None, None).unwrap();
    }

    #[test]
    fn test_wal_version_read_error_has_path() {
        let tmp_dir = tempfile::tempdir().unwrap();
        // A directory can be opened, but not read as a file.
        let path = wal_file_path(tmp_dir.path(), 2);
        fs::create_dir(&path).unwrap();
        let err = check_wal_versions(&[tmp_dir.path()], 4).unwrap_err();
        assert!(matches!(err, Error::Io(_)), "{:?}", err);
        let msg = err.to_string();
        assert!(msg.contains(path.to_str().unwrap()), "{}", msg);
        assert!(msg.contains("directory"), "{}", msg);
    }

    // The lock does not exclude the process that holds it, so another process
    // opens the engine: this test again, with the directory in `DIR_ENV`.
    #[test]
    fn test_lock_before_reading_wal_files() {
        const DIR_ENV: &str = "RFENGINE_TEST_LOCKED_DIR";
        if let Some(dir) = std::env::var_os(DIR_ENV) {
            let _ = RfEngine::open(Path::new(&dir), &Config::new(128 * 1024), None, None);
            return;
        }

        let tmp_dir = tempfile::tempdir().unwrap();
        let dir_path = tmp_dir.path();
        let mut lock = fslock::LockFile::open(&dir_path.join("LOCK")).unwrap();
        lock.lock().unwrap();
        // The process would fail with another error if it read this one.
        fs::create_dir(wal_file_path(dir_path, 0)).unwrap();

        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["load::tests::test_lock_before_reading_wal_files", "--exact"])
            .arg("--nocapture")
            .env(DIR_ENV, dir_path)
            .output()
            .unwrap();
        assert!(!output.status.success());
        let msg = String::from_utf8_lossy(&output.stderr);
        assert!(msg.contains("rfengine lock failed"), "{}", msg);
        // The files of the engine that holds the lock are not touched.
        assert!(!wal_file_path(dir_path, 1).exists());
    }

    #[test]
    fn test_wal_dirs_of_one_store() {
        init_logger();
        let tmp_dir = tempfile::tempdir().unwrap();
        let dir_path = tmp_dir.path();
        let sync_path = dir_path.join("wal-sync");
        let secondary_path = dir_path.join("wal-secondary");
        let mut cfg = Config::new(128 * 1024);
        cfg.wal_sync_dir = sync_path.to_str().unwrap().to_owned();
        cfg.wal_secondary_dir = secondary_path.to_str().unwrap().to_owned();
        let rotate_len = cfg.epoch_rotate_len;
        let check = || {
            check_wal_dirs_of_one_store(
                dir_path,
                Some(&sync_path),
                Some(&secondary_path),
                rotate_len,
            )
        };
        let assert_refused = |expected: &str| match check() {
            Err(Error::Open(msg)) => assert!(msg.contains(expected), "{}", msg),
            res => panic!("unexpected result {:?}", res),
        };

        // Nothing is written yet.
        let engine = RfEngine::open(dir_path, &cfg, None, None).unwrap();
        check().unwrap();
        for idx in 1..=3 {
            let mut wb = WriteBatch::new();
            for peer_id in 1..=20 {
                wb.append_raft_log(peer_id, peer_id, 1, &make_log_data(idx, 128));
            }
            engine.write(wb).unwrap();
        }
        engine.stop_worker(true);
        drop(engine);
        check().unwrap();

        // The async WAL lost its batches, and gets them again from the sync WAL.
        let async_wal = wal_file_name(dir_path, 1, rotate_len);
        let sync_wal = wal_file_name(&sync_path, 1, rotate_len);
        let first_batch = WalHeader::len() as u64;
        let file = OpenOptions::new().write(true).open(&async_wal).unwrap();
        file.write_all_at(&[0u8; BATCH_HEADER_SIZE], first_batch)
            .unwrap();
        assert_refused("no raft logs in common");
        let engine = RfEngine::open(dir_path, &cfg, None, None).unwrap();
        engine.stop_worker(true);
        drop(engine);
        // The same batches, with the peers in another order.
        assert!(fs::read(&async_wal).unwrap() != fs::read(&sync_wal).unwrap());
        check().unwrap();

        // A directory that is one batch behind.
        let secondary_wal = wal_file_name(&secondary_path, 1, rotate_len);
        let mut it = WalIterator::new(&secondary_path, 1, rotate_len).unwrap();
        let mut offsets = vec![first_batch];
        it.iterate_batch(|_, offset| offsets.push(offset)).unwrap();
        assert_eq!(offsets.len(), 4);
        let file = OpenOptions::new().write(true).open(&secondary_wal).unwrap();
        file.write_all_at(&[0u8; BATCH_HEADER_SIZE], offsets[2])
            .unwrap();
        check().unwrap();

        // The first batch is the same, the second is not.
        let wal = fs::read(&sync_wal).unwrap();
        let third = &wal[offsets[2] as usize..offsets[3] as usize];
        file.write_all_at(third, offsets[1]).unwrap();
        assert_refused("they do not belong to the same store");

        // The same, and the first directory ends before that batch.
        let file = OpenOptions::new().write(true).open(&async_wal).unwrap();
        file.write_all_at(&[0u8; BATCH_HEADER_SIZE], offsets[1])
            .unwrap();
        assert_refused(&format!(
            "{} and {} have different raft logs",
            sync_path.display(),
            secondary_path.display()
        ));
    }

    // A file that cannot come from a newer version opens as before.
    #[test]
    fn test_open_with_unwritten_or_older_wal_files() {
        init_logger();
        let tmp_dir = tempfile::tempdir().unwrap();
        let dir_path = tmp_dir.path();
        let mut cfg = Config::new(128 * 1024);
        cfg.disable_compaction = true;
        let rotate_len = cfg.epoch_rotate_len;

        // Epoch 1 is the only one that is written, the other files are empty.
        let engine = RfEngine::open(dir_path, &cfg, None, None).unwrap();
        let mut wb = WriteBatch::new();
        wb.append_raft_log(1, 2, 1, &make_log_data(1, 128));
        engine.write(wb).unwrap();
        drop(engine);

        let unused = wal_file_name(dir_path, 2, rotate_len);
        let mut old_header = [0u8; 8192];
        let v1_file = wal_file_name(dir_path, 1, rotate_len);
        old_header[..4096].copy_from_slice(&fs::read(v1_file).unwrap()[..4096]);
        old_header[8..16].copy_from_slice(&1u64.to_le_bytes());
        for content in [&[][..], &[0u8; 8192][..], &[7u8; 8192][..], &old_header[..]] {
            fs::write(&unused, content).unwrap();
            let engine = RfEngine::open(dir_path, &cfg, None, None).unwrap();
            assert_eq!(engine.get_last_index(1), Some(1));
        }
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
