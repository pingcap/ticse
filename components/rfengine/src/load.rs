// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use std::{fs, fs::File, io, os::unix::fs::FileExt, path::Path};

use byteorder::{ByteOrder, LittleEndian};
use bytes::Buf;
use tikv_util::info;

use crate::{log_batch::RaftLogOp, manifest::Manifest, write_batch::PeerBatch, *};

impl RfEngineCore {
    pub(crate) fn load(&mut self, manifest: &Manifest) -> Result<(u32, u64)> {
        for (&peer_id, peer_meta) in &manifest.peers {
            let peer_ref = self.get_or_init_peer_data(peer_id, peer_meta.region_id);
            let mut peer_data = peer_ref.write().unwrap();
            peer_data.meta.merge(peer_meta, false);
            drop(peer_data);
            drop(peer_ref);
            for file in &peer_meta.files {
                self.load_raft_log_file(
                    peer_id,
                    peer_meta.region_id,
                    file.first_index,
                    file.last_index,
                )?;
            }
        }
        let mut epoch_id = manifest.epoch_id + 1;
        let mut wal_offset = 0;
        if wal_exists(self.wal_dir(), epoch_id) {
            wal_offset = self.load_wal_file(epoch_id)?;
        }
        while wal_exists(self.wal_dir(), epoch_id + 1) {
            self.task_sender.send(Task::Rotate { epoch_id }).unwrap();
            epoch_id += 1;
            wal_offset = self.load_wal_file(epoch_id)?;
        }
        let mut writer = self.writer.lock().unwrap();
        // Delete the following 7 lines and function get_wal_header at the next wal
        // upgrade.
        if !self.is_empty() {
            match self.get_wal_header(epoch_id) {
                Ok(wal_header) => writer.version = wal_header.version,
                Err(Error::Eof) => {}
                Err(e) => return Err(e),
            };
        }
        writer.open_file(epoch_id, wal_offset)?;
        Ok((epoch_id, wal_offset))
    }

    pub(crate) fn get_wal_header(&self, mut epoch_id: u32) -> Result<WalHeader> {
        loop {
            match check_wal_header(self.wal_dir(), epoch_id) {
                Ok(wal_header) => {
                    return Ok(wal_header);
                }
                Err(Error::Eof) => {
                    epoch_id -= 1;
                }
                Err(e) => return Err(e),
            };
        }
    }

    pub(crate) fn load_wal_file(&mut self, epoch_id: u32) -> Result<u64> {
        info!("load wal {}", epoch_id);
        let mut it = WalIterator::new(self.dir.clone(), epoch_id, None);
        let iter_fn = |new_data: PeerBatch| {
            let peer_ref = self.get_or_init_peer_data(new_data.peer_id, new_data.meta.region_id);
            let mut peer_data = peer_ref.write().unwrap();
            let _ = peer_data.apply(&new_data);
        };
        it.iterate(iter_fn, 0)?;
        if let Some(sync_dir) = self.wal_sync_dir.as_ref() {
            // The wal file in wal_sync_dir may have more data than the wal files default
            // wal dir, we iterate from the end offset
            let mut sync_it = WalIterator::new(sync_dir.clone(), epoch_id, None);
            let async_dir = self.dir.as_path();
            let async_offset = it.offset;
            sync_it.iterate(iter_fn, async_offset)?;
            if sync_it.offset > async_offset {
                // The wal_sync_dir has more data, copy the extra data to the default wal dir.
                catch_up_async_wal_file(
                    epoch_id,
                    async_dir,
                    async_offset,
                    sync_dir.as_path(),
                    sync_it.offset,
                )?;
                return Ok(sync_it.offset);
            }
        }
        Ok(it.offset)
    }

    pub(crate) fn load_raft_log_file(
        &mut self,
        peer_id: u64,
        region_id: u64,
        first: u64,
        last: u64,
    ) -> Result<()> {
        let rlog_filename = raft_log_file_name(&self.dir, peer_id, first, last);
        let bin = fs::read(rlog_filename)?;
        // See format in Worker::write_raft_log_file
        let header = RlogHeader::decode(bin.as_slice())?;
        let mut data = &bin[RlogHeader::len()..];
        let mut end_offs = vec![];
        for _ in 0..header.count {
            end_offs.push(data.get_u32_le());
        }
        let peer_data_ref = self.get_or_init_peer_data(peer_id, region_id);
        let mut peer_data = peer_data_ref.write().unwrap();
        for i in 0..header.count as usize {
            if first + i as u64 <= peer_data.truncated_idx {
                continue;
            }
            let start_off = if i == 0 {
                0usize
            } else {
                end_offs[i - 1] as usize
            };
            let end_off = end_offs[i] as usize;
            let log_data = &data[start_off..end_off - 4];
            let checksum = LittleEndian::read_u32(&data[end_off - 4..]);
            if checksum != crc32c::crc32c(log_data) {
                return Err(Error::Corruption("checksum mismatch".to_owned()));
            }
            let raft_log = RaftLogOp::decode(log_data);
            peer_data.raft_logs.append(raft_log);
        }
        Ok(())
    }
}

pub(crate) fn wal_exists(dir: &Path, epoch_id: u32) -> bool {
    check_wal_header(dir, epoch_id).is_ok()
}

pub(crate) fn catch_up_async_wal_file(
    epoch_id: u32,
    async_dir: &Path,
    async_offset: u64,
    sync_dir: &Path,
    sync_offset: u64,
) -> io::Result<()> {
    assert!(sync_offset >= async_offset);
    if sync_offset == async_offset {
        return Ok(());
    }
    let sync_wal = wal_file_name(sync_dir, epoch_id);
    let sync_wal_file = File::open(sync_wal).unwrap();
    let extra_data_len = (sync_offset - async_offset) as usize;
    let mut extra_data = vec![0; extra_data_len];
    sync_wal_file.read_exact_at(&mut extra_data, async_offset)?;
    let async_wal = wal_file_name(async_dir, epoch_id);
    let async_wal_file = File::options().write(true).open(async_wal.as_path())?;
    async_wal_file.write_all_at(&extra_data, async_offset)?;
    async_wal_file.sync_data()
}
