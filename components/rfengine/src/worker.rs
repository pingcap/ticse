// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    cmp::min,
    collections::{HashMap, VecDeque},
    fs,
    fs::File,
    io::{Read, Seek, SeekFrom},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU32, Ordering},
        Arc, RwLock,
    },
    thread,
};

use bytes::{Buf, BufMut, Bytes};
use engine_traits::ObjectStorage;
use file_system::{DirectWriter, IORateLimitMode, IOType};
use rfenginepb::{RaftLogFile, StoreBackupMeta, WalChunk, ChangeSet};
use slog_global::*;
use tikv_util::{mpsc::Receiver, time::Instant};

use crate::{log_batch::RaftLogBlock, manifest::Manifest, write_batch::PeerBatch, *};

const MAX_WAL_CHUNK_SIZE: u64 = 8 * 1024 * 1024;
const MIN_RAFT_LOG_FILE_SIZE: usize = 8 * 1024 * 1024;

pub(crate) struct Worker {
    dir: PathBuf,
    manifest: Manifest,
    writer: DirectWriter,
    task_rx: Receiver<Task>,
    buf: Vec<u8>,
    compacted_epoch: Arc<AtomicU32>,
    backed_up_rlog_files: RwLock<HashMap<u64, Vec<RaftLogFile>>>,
}

impl Worker {
    pub(crate) fn new(
        dir: PathBuf,
        task_rx: Receiver<Task>,
        manifest: Manifest,
        compacted_epoch: Arc<AtomicU32>,
    ) -> Self {
        let rate_limiter = Arc::new(file_system::IORateLimiter::new(
            IORateLimitMode::WriteOnly,
            true,
            false,
        ));
        rate_limiter.set_io_rate_limit(128 * 1024 * 1024);
        let writer = DirectWriter::new(rate_limiter, IOType::Compaction);
        Self {
            dir,
            manifest,
            writer,
            task_rx,
            buf: vec![],
            compacted_epoch,
            backed_up_rlog_files: RwLock::default(),
        }
    }

    pub(crate) fn run(&mut self) {
        while let Ok(task) = self.task_rx.recv() {
            match task {
                Task::Rotate { epoch_id } => {
                    if let Err(err) = self.compact(epoch_id) {
                        let engine_id = self.manifest.get_engine_id();
                        error!(
                            "{}: failed to compact epoch {} {:?}",
                            engine_id, epoch_id, err
                        );
                    }
                }
                Task::Truncates(truncates) => drop(truncates),
                Task::Close => return,
                Task::Backup(backup_task) => {
                    if backup_task.config.incremental {
                        self.incremental_backup(backup_task);
                    } else {
                        self.full_backup(backup_task);
                    }
                }
            }
        }
    }

    fn compact(&mut self, epoch_id: u32) -> Result<()> {
        let timer = Instant::now_coarse();
        let mut batch = WriteBatch::default();
        let mut it = WALIterator::new(self.dir.clone(), epoch_id);
        it.iterate(|region_batch| {
            batch.merge_peer(region_batch);
        })?;
        let mut change_set = rfenginepb::ChangeSet::default();
        change_set.set_epoch_id(epoch_id);
        let mut generated_files = 0;
        for (_, mut peer_batch) in batch.peers {
            let mut peer_meta_pb = rfenginepb::PeerMeta::default();
            peer_meta_pb.set_peer_id(peer_batch.peer_id);
            peer_meta_pb.set_region_id(peer_batch.meta.region_id);
            peer_meta_pb.set_truncated_index(peer_batch.truncated_idx);
            for (k, v) in &peer_batch.meta.states {
                let mut state_pb = rfenginepb::PeerState::new();
                state_pb.set_key(k.to_vec());
                state_pb.set_value(v.to_vec());
                peer_meta_pb.mut_states().push(state_pb);
            }
            peer_batch.truncate(peer_batch.truncated_idx);
            if !peer_batch.raft_logs.is_empty() {
                let file = self.write_raft_log_file(peer_batch)?;
                peer_meta_pb.mut_files().push(file);
                generated_files += 1;
            }
            change_set.mut_peers().push(peer_meta_pb);
        }
        let _ = file_system::sync_dir(self.dir.as_path());
        let engine_id = self.manifest.get_engine_id();
        info!(
            "{}: epoch {} compact wal file generated {} files",
            engine_id, epoch_id, generated_files,
        );
        self.manifest.handle_compaction(change_set)?;
        ENGINE_COMPACT_WAL_DURATION_HISTOGRAM.observe(timer.saturating_elapsed_secs());
        self.compacted_epoch.store(epoch_id, Ordering::SeqCst);
        Ok(())
    }

    // rfenginepb::RaftLogFile format:
    // RlogHeader + [endoffset] + [RaftLogOp + checksum]
    fn write_raft_log_file(&mut self, peer_batch: PeerBatch) -> Result<rfenginepb::RaftLogFile> {
        let first = peer_batch.raft_logs.front().unwrap().index;
        let last = peer_batch.raft_logs.back().unwrap().index;
        let filename = raft_log_file_name(self.dir.as_path(), peer_batch.peer_id, first, last);
        self.buf.truncate(0);
        let header = RlogHeader::new(peer_batch.raft_logs.len() as u32);
        header.encode_to(&mut self.buf);
        // Write index first to make the file addressable.
        let mut log_end_off = 0;
        for rlog in &peer_batch.raft_logs {
            log_end_off += rlog.encoded_len() as u32 + 4 /* checksum */;
            self.buf.put_u32_le(log_end_off);
        }
        for rlog in &peer_batch.raft_logs {
            let origin_len = self.buf.len();
            rlog.encode_to(&mut self.buf);
            let checksum = crc32c::crc32c(&self.buf[origin_len..]);
            self.buf.put_u32_le(checksum);
        }
        self.writer.write_to_file(&self.buf, &filename)?;
        let mut file = rfenginepb::RaftLogFile::default();
        file.first_index = first;
        file.last_index = last;
        Ok(file)
    }

    fn full_backup(&mut self, task: BackupTask) {
        let engine_id = self.manifest.get_engine_id();
        info!("{}: start backup task", engine_id);
        let wal_epoch = self.manifest.epoch_id + 1;
        let mut objects = vec![];
        let mut backup_meta = StoreBackupMeta::default();
        backup_meta.set_store_id(engine_id);
        match self.backup_wal(&mut backup_meta, wal_epoch, 0, task.file_off) {
            Ok(mut objs) => objects.append(&mut objs),
            Err(e) => {
                (task.callback)(Err(format!("backup wal failed {:?}", e)));
                return;
            }
        }
        let mut manifest = self.manifest.to_change_set(true); // Exclude tombstone peers.
        match self.backup_raft_log_files(&mut manifest, MIN_RAFT_LOG_FILE_SIZE) {
            Ok(mut objs) => objects.append(&mut objs),
            Err(e) => {
                (task.callback)(Err(format!("backup raft log failed {:?}", e)));
                return;
            }
        }
        backup_meta.set_manifest(manifest);
        let total_size: usize = objects.iter().map(|(_, data)| data.len()).sum();
        info!(
            "backup read file count: {}, size: {}",
            objects.len(),
            total_size
        );
        // Starts a background task in case the object storage is slow and blocking WAL compaction.
        thread::spawn(move || {
            if let Err(err) = task.object_storage.put_objects(objects) {
                (task.callback)(Err(err));
                return;
            }
            (task.callback)(Ok(backup_meta));
        });
    }

    fn adjust_backed_up_rlog_files(
        &mut self,
        peer_id: u64,
        min_index: u64,
        new_files: &[RaftLogFile],
    ) {
        let mut backed_up_files = self.backed_up_rlog_files.write().unwrap();
        if let Some(fs) = backed_up_files.get_mut(&peer_id) {
            fs.append(&mut new_files.to_owned());
            fs.dedup_by(|l, r| l.first_index == r.first_index && l.last_index == r.last_index);
            fs.sort_by(|l, r| l.first_index.cmp(&r.first_index));
            fs.retain(|f| f.last_index >= min_index);
        } else {
            backed_up_files.insert(peer_id, new_files.to_owned());
        }
    }

    fn maybe_reload_backed_up_rlog_files(&mut self) {
        if !self.backed_up_rlog_files.read().unwrap().is_empty() {
            return;
        }
    }

    // Return the backed up files which have intersection with peer_rlog_files
    // and the remain peer_rlog_files which are not covered
    fn find_backed_up_rlog_files(
        &self,
        peer_id: u64,
        peer_rlog_files: &[RaftLogFile],
    ) -> (Vec<RaftLogFile>, VecDeque<RaftLogFile>) {
        let mut intersection_files = vec![];
        let mut remain_files: VecDeque<RaftLogFile> = peer_rlog_files.iter().cloned().collect();
        // backed_up_files is sorted.
        if let Some(backed_up_files) = self.backed_up_rlog_files.write().unwrap().get(&peer_id) {
            while !remain_files.is_empty() {
                let front = remain_files.front().unwrap();
                if let Some(f) = backed_up_files.iter().find(|f| {
                    f.first_index <= front.first_index && f.last_index >= front.last_index
                }) {
                    remain_files.pop_front();
                    // intersection_files is sorted, so only need judge the last one.
                    if intersection_files.is_empty() || intersection_files.last().unwrap() != f {
                        intersection_files.push(f.clone());
                    }
                } else {
                    // break at the first uncovered file.
                    break;
                }
            }
        }
        (intersection_files, remain_files)
    }

    fn backup_raft_log_files(
        &mut self,
        manifest: &mut rfenginepb::ChangeSet,
        min_file_size: usize,
    ) -> Result<Vec<(String, Bytes)>> {
        let store_id = self.manifest.get_engine_id();
        let mut objects = vec![];
        self.maybe_reload_backed_up_rlog_files();
        for peer in manifest.mut_peers().iter_mut() {
            let peer_id = peer.get_peer_id();
            let mut peer_rlog_files = peer.get_files().to_vec();
            peer_rlog_files.sort_by(|l, r| l.first_index.cmp(&r.first_index));
            let mut cur_start_index = u64::MAX; // invalid index
            let mut last_end_index = 0;
            let mut rlog_data = vec![];
            let min_index = peer_rlog_files.last().map_or(u64::MAX, |f| f.first_index);
            let (mut group_rlog_files, peer_rlog_files) =
                self.find_backed_up_rlog_files(peer_id, &peer_rlog_files);
            let mut new_group_files = vec![];
            for file in peer_rlog_files {
                if cur_start_index == u64::MAX {
                    cur_start_index = file.first_index;
                }
                last_end_index = file.last_index;
                let file_name =
                    raft_log_file_name(&self.dir, peer_id, file.first_index, file.last_index);
                let mut data = fs::read(&file_name)?;
                rlog_data.append(&mut data);
                if rlog_data.len() >= min_file_size {
                    let rlog_key =
                        raft_log_file_key(store_id, peer_id, cur_start_index, file.last_index);
                    objects.push((rlog_key, Bytes::from(rlog_data.clone())));
                    let mut rlog_file = RaftLogFile::new();
                    rlog_file.first_index = cur_start_index;
                    rlog_file.last_index = file.last_index;
                    new_group_files.push(rlog_file);
                    rlog_data.clear();
                    cur_start_index = u64::MAX;
                }
            }
            if !rlog_data.is_empty() {
                let rlog_key =
                    raft_log_file_key(store_id, peer_id, cur_start_index, last_end_index);
                objects.push((rlog_key, Bytes::from(rlog_data)));
                let mut rlog_file = RaftLogFile::new();
                rlog_file.first_index = cur_start_index;
                rlog_file.last_index = last_end_index;
                new_group_files.push(rlog_file);
            }
            self.adjust_backed_up_rlog_files(peer_id, min_index, &new_group_files);
            group_rlog_files.append(&mut new_group_files);
            peer.set_files(group_rlog_files.into());
        }
        Ok(objects)
    }

    fn backup_wal(
        &mut self,
        backup_meta: &mut StoreBackupMeta,
        wal_epoch: u32,
        start_off: u64,
        end_off: u64,
    ) -> Result<Vec<(String, Bytes)>> {
        let wal_file_name = wal_file_name(&self.dir, wal_epoch);
        let mut wal_file = File::open(&wal_file_name)?;
        let mut chunks = vec![];
        let mut total_size = 0;
        let backup_size = end_off - start_off;
        while total_size < backup_size {
            let chunk_size = min(MAX_WAL_CHUNK_SIZE, backup_size - total_size);
            let chunk = vec![0u8; chunk_size as usize];
            chunks.push(chunk);
            total_size += chunk_size;
        }
        let mut objects = vec![];
        let mut offset = start_off;
        if offset > 0 {
            wal_file.seek(SeekFrom::Start(offset))?;
        }
        for mut chunk in chunks.drain(..) {
            wal_file.read_exact(chunk.as_mut_slice())?;
            let mut wal_chunk = WalChunk::default();
            wal_chunk.set_epoch(wal_epoch);
            wal_chunk.set_start_off(offset as u64);
            wal_chunk.set_end_off(offset + chunk.len() as u64);
            let wal_key = wal_file_key(
                backup_meta.get_store_id(),
                wal_chunk.get_epoch(),
                wal_chunk.get_start_off(),
                wal_chunk.get_end_off(),
            );
            backup_meta.mut_wal_chunks().push(wal_chunk);
            offset += chunk.len() as u64;
            objects.push((wal_key, Bytes::from(chunk)));
        }
        Ok(objects)
    }

    fn incremental_backup(&mut self, mut task: BackupTask) {
        let engine_id = self.manifest.get_engine_id();
        let wal_epoch = self.manifest.epoch_id + 1;
        // If epoch is not matched, fallback to full backup.
        if wal_epoch != task.config.wal_epoch {
            warn!(
                "Fallback to full backup as wal epoch changed, cur: {}, input:{}",
                wal_epoch, task.config.wal_epoch
            );
            task.config.incremental = false;
            task.config.start_offset = 0;
            return self.full_backup(task);
        }
        if task.file_off < task.config.start_offset {
            return (task.callback)(Err(format!(
                "WAL offset invalid, current {}, given start {}",
                task.file_off, task.config.start_offset
            )));
        }
        info!(
            "Engine {} start incremental backup task, epoch {}",
            engine_id, wal_epoch
        );
        let mut backup_meta = StoreBackupMeta::default();
        backup_meta.set_store_id(engine_id);
        let mut objects = vec![];
        match self.backup_wal(
            &mut backup_meta,
            wal_epoch,
            task.config.start_offset,
            task.file_off,
        ) {
            Ok(mut objs) => objects.append(&mut objs),
            Err(e) => {
                return (task.callback)(Err(format!("Backup WAL failed {:?}", e)));
            }
        }
        let total_size: usize = objects.iter().map(|(_, data)| data.len()).sum();
        info!(
            "incremental backup read file count: {}, size: {}",
            objects.len(),
            total_size
        );
        // Starts a background task in case the object storage is slow and blocking WAL compaction.
        thread::spawn(move || {
            if let Err(err) = task.object_storage.put_objects(objects) {
                return (task.callback)(Err(err));
            }
            (task.callback)(Ok(backup_meta));
        });
    }
}

pub(crate) fn raft_log_file_name(dir: &Path, peer_id: u64, first: u64, last: u64) -> PathBuf {
    dir.join(format!(
        "{:016x}_{:016x}_{:016x}.rlog",
        peer_id, first, last,
    ))
}

pub(crate) fn raft_log_file_key(store_id: u64, peer_id: u64, first: u64, last: u64) -> String {
    format!(
        "{:016x}/p{:016x}/{:016x}_{:016x}.rlog",
        store_id, peer_id, first, last
    )
}

pub(crate) fn wal_file_key(store_id: u64, epoch_id: u32, start_off: u64, end_off: u64) -> String {
    format!(
        "{:016x}/e{:08x}/{:016x}_{:016x}.wal",
        store_id, epoch_id, start_off, end_off
    )
}

/// Magic Number of rlog files. It's picked by running
///    echo rfengine.rlog | sha1sum
/// and taking the leading 64 bits.
const RLOG_MAGIC_NUMBER: u64 = 0x50ed2c1e89d6aa91;

#[derive(Clone, Copy)]
#[repr(u64)]
enum RlogVersion {
    V1 = 1,
}

pub(crate) struct RlogHeader {
    version: RlogVersion,
    pub(crate) count: u32,
}

impl RlogHeader {
    pub(crate) fn new(count: u32) -> Self {
        Self {
            version: RlogVersion::V1,
            count,
        }
    }

    pub(crate) const fn len() -> usize {
        20 // magic number + version + count
    }

    fn encode_to(&self, buf: &mut Vec<u8>) {
        buf.put_u64_le(RLOG_MAGIC_NUMBER);
        buf.put_u64_le(self.version as u64);
        buf.put_u32_le(self.count);
    }

    pub(crate) fn decode(mut buf: &[u8]) -> Result<Self> {
        if buf.len() < Self::len() {
            return Err(Error::Corruption("rlog header mismatch".to_owned()));
        }
        let magic_number = buf.get_u64_le();
        if magic_number != RLOG_MAGIC_NUMBER {
            return Err(Error::Corruption("rlog magic number mismatch".to_owned()));
        }
        let version = buf.get_u64_le();
        if version != RlogVersion::V1 as u64 {
            return Err(Error::Corruption("rlog version mismatch".to_owned()));
        }
        let count = buf.get_u32_le();
        Ok(Self {
            version: RlogVersion::V1,
            count,
        })
    }
}

pub(crate) fn wal_file_name(dir: &Path, epoch_id: u32) -> PathBuf {
    let idx = epoch_to_idx(epoch_id);
    dir.join(format!("{}.wal", idx))
}

pub(crate) enum Task {
    Rotate { epoch_id: u32 },
    Truncates(Vec<Vec<RaftLogBlock>>),
    Close,
    Backup(BackupTask),
}

#[derive(Default, Debug, Serialize, Deserialize)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
// If incremental is true, backup the same `epoch` WAL from the `start_offset`
pub struct BackupConfig {
    pub cluster_id: u64,
    pub store_id: u64,
    pub incremental: bool,
    pub wal_epoch: u32,
    pub start_offset: u64,
}
pub struct BackupTask {
    pub object_storage: Box<dyn ObjectStorage>,
    pub callback: Box<dyn FnOnce(std::result::Result<StoreBackupMeta, String>) + Send>,
    pub(crate) file_off: u64,
    pub(crate) config: BackupConfig,
}

impl BackupTask {
    pub fn new(
        object_storage: Box<dyn ObjectStorage>,
        callback: Box<dyn FnOnce(std::result::Result<StoreBackupMeta, String>) + Send>,
        config: BackupConfig,
    ) -> Self {
        Self {
            file_off: 0,
            object_storage,
            callback,
            config,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::HashMap,
        fs, iter,
        sync::atomic::{AtomicU32, AtomicU64},
    };

    use rand::{distributions::Alphanumeric, Rng};
    use rfenginepb::{ChangeSet, RaftLogFile};
    use tikv_util::defer;

    use crate::{
        log_batch::{RaftLogOp, RaftLogs},
        manifest::{persist_change_set, Manifest},
        raft_log_file_name,
        write_batch::PeerBatch,
        RfEngine, WalWriter, Worker,
    };

    fn generate_random_str() -> Vec<u8> {
        let mut rng = rand::thread_rng();
        let len = rng.gen::<usize>() % 1024 + 1;
        iter::repeat(())
            .map(|()| rng.sample(Alphanumeric))
            .take(len)
            .collect()
    }

    fn parse_to_u64(str: &str) -> u64 {
        let str = str.to_owned();
        let str = str.trim_start_matches('0').to_owned();
        let mut ret: u64 = 0;
        for byte in str.into_bytes() {
            let num = if (b'0'..=b'9').contains(&byte) {
                byte - b'0'
            } else if (b'a'..=b'z').contains(&byte) {
                byte - b'a' + 10
            } else {
                panic!("invalid char");
            };
            ret = ret * 16 + num as u64;
        }
        ret
    }

    // return (store_id, peer_id, first_index, last_index)
    fn parse_rlog_backup_key(key: String) -> (u64, u64, u64, u64) {
        let split = key.split('/').collect::<Vec<&str>>();
        let store_id: u64 = parse_to_u64(split[0]);
        let peer_id_str = split[1].to_owned();
        let peer_id: u64 = parse_to_u64(peer_id_str.trim_start_matches('p'));
        let index_str = split[2].to_owned();
        let index_str = index_str.trim_end_matches(".rlog");
        let splits = index_str.split('_').collect::<Vec<&str>>();
        let first_index: u64 = parse_to_u64(splits[0]);
        let last_index: u64 = parse_to_u64(splits[1]);
        (store_id, peer_id, first_index, last_index)
    }

    #[test]
    fn test_backup_raft_log_files() {
        let tmp_dir = tempfile::tempdir().unwrap();
        let tmp_path = tmp_dir.path();
        defer!(fs::remove_dir_all(tmp_path).unwrap());
        let (_, rx) = tikv_util::mpsc::unbounded();
        let engine_id = 999;
        let manifest = Manifest::open(tmp_path, AtomicU64::new(engine_id).into()).unwrap();
        let mut worker = Worker::new(
            tmp_path.to_path_buf(),
            rx,
            manifest,
            AtomicU32::new(0).into(),
        );
        let mut cs = ChangeSet::new();
        let mut peer_rlog_files = HashMap::new();
        for i in 100..103 {
            // peers
            let peer_id = i;
            let mut meta_pb = rfenginepb::PeerMeta::new();
            meta_pb.set_peer_id(peer_id);
            meta_pb.set_region_id(i * 2);
            meta_pb.set_truncated_index(i * 10);
            let mut files = vec![];
            for j in 0..100 {
                // files
                let mut raft_log_file = rfenginepb::RaftLogFile::default();
                let first_index = j * 100;
                let last_index = (j + 1) * 100 - 1;
                raft_log_file.set_first_index(first_index);
                raft_log_file.set_last_index(last_index);
                meta_pb.mut_files().push(raft_log_file);
                let file_name = raft_log_file_name(tmp_path, peer_id, first_index, last_index);
                let content = generate_random_str();
                fs::write(file_name, &content).unwrap();
                files.push(content);
            }
            peer_rlog_files.insert(peer_id, files);
            cs.mut_peers().push(meta_pb);
        }
        let objects = worker.backup_raft_log_files(&mut cs, 1024).unwrap();
        for (key, object) in &objects {
            let (store_id, peer_id, first_index, last_index) = parse_rlog_backup_key(key.clone());
            println!(
                "rlog backup key {}, store id {}, peer id {}, first index {}, last index {}",
                key, store_id, peer_id, first_index, last_index
            );
            assert_eq!(store_id, engine_id);
            let rlog_files = peer_rlog_files[&peer_id].clone();
            let start_idx = first_index / 100;
            let end_idx = (last_index + 1) / 100 - 1;
            let mut tmp_data = vec![];
            for i in start_idx..=end_idx {
                let mut file = rlog_files[i as usize].clone();
                tmp_data.append(&mut file);
            }
            assert_eq!(tmp_data.len(), object.len(), "peer id {}", peer_id);
            assert_eq!(tmp_data, object.to_vec(), "peer id {}", peer_id);
            // validate the grouped raft log files
            let peer = cs
                .get_peers()
                .iter()
                .find(|p| p.peer_id == peer_id)
                .unwrap();
            peer.get_files()
                .iter()
                .find(|f| f.first_index == first_index && f.last_index == last_index)
                .unwrap();
        }
        let mut file_cnt = 0;
        cs.get_peers()
            .iter()
            .for_each(|p| file_cnt += p.files.len());
        assert_eq!(file_cnt, objects.len());
    }

    fn generate_rlog_files(
        worker: &mut Worker,
        raft_logs: &mut RaftLogs,
        peer_id: u64,
        region_id: u64,
        first_index: u64,
        last_index: u64,
    ) -> rfenginepb::RaftLogFile {
        let mut peer_batch = PeerBatch::new(peer_id, region_id);
        for index in first_index..=last_index {
            let op = RaftLogOp {
                index,
                term: index as u32,
                e_type: 1,
                context: 2,
                data: generate_random_str().into(),
            };
            peer_batch.append_raft_log(op.clone());
            raft_logs.append(op);
        }
        worker.write_raft_log_file(peer_batch).unwrap()
    }

    #[test]
    fn test_backup_and_load_raft_log_files() {
        let tmp_dir = tempfile::tempdir().unwrap();
        let tmp_path = tmp_dir.path();
        defer!(fs::remove_dir_all(tmp_path).unwrap());
        let (_, rx) = tikv_util::mpsc::unbounded();
        let engine_id = 1999;
        let manifest = Manifest::open(tmp_path, AtomicU64::new(engine_id).into()).unwrap();
        let mut worker = Worker::new(
            tmp_path.to_path_buf(),
            rx,
            manifest,
            AtomicU32::new(0).into(),
        );
        let mut cs = ChangeSet::new();
        let mut peer_data_map = HashMap::new();
        for i in 100..103 {
            // peers
            let peer_id = i;
            let region_id = peer_id * 2;
            let mut meta_pb = rfenginepb::PeerMeta::new();
            meta_pb.set_peer_id(peer_id);
            meta_pb.set_region_id(region_id);
            meta_pb.set_truncated_index(0);
            let mut peer_raft_log = RaftLogs::default();
            for j in 0..100 {
                let first_index = j * 100 + 1;
                let last_index = (j + 1) * 100;
                let raft_log_file = generate_rlog_files(
                    &mut worker,
                    &mut peer_raft_log,
                    peer_id,
                    region_id,
                    first_index,
                    last_index,
                );
                meta_pb.mut_files().push(raft_log_file);
            }
            cs.mut_peers().push(meta_pb);
            cs.epoch_id += 1;
            peer_data_map.insert(peer_id, peer_raft_log);
        }
        // 1. backup
        let objects = worker.backup_raft_log_files(&mut cs, 1024).unwrap();

        // 2. restore to new dir
        let tmp_dir2 = tempfile::tempdir().unwrap();
        let tmp_path2 = tmp_dir2.path();
        defer!(fs::remove_dir_all(tmp_path2).unwrap());
        // restore raft log files
        for (key, object) in objects {
            let (_, peer_id, first_index, last_index) = parse_rlog_backup_key(key.clone());
            let file_name = raft_log_file_name(tmp_path2, peer_id, first_index, last_index);
            fs::write(file_name, object).unwrap();
        }
        // restore manifest file
        let manifest = Manifest::open(tmp_path2, AtomicU64::new(engine_id).into()).unwrap();
        persist_change_set(&manifest.file, 0, &cs).unwrap();

        // 3. open RfEngine with restored dir.
        let wal_size = 4 * 1024 * 1024;
        // Hack wal file to let RfEngine::open pass.
        let mut wal_writer = WalWriter::new(
            tmp_path2,
            wal_size,
            1024,
            AtomicU32::new(cs.epoch_id + 1).into(),
        );
        wal_writer.open_file(cs.epoch_id + 1, 0).unwrap();
        // checksum inner should succeeds.
        let engine = RfEngine::open(tmp_path2, wal_size, 1024).unwrap();
        // 4. Check peer data, restored data should be same with previous one.
        for peer_id in 100..103 {
            let cache_peer_data = peer_data_map.get(&peer_id).unwrap();
            for index in 1..=1000 {
                let entry1 = cache_peer_data.get(index);
                let entry2 = engine.get_raft_entry(peer_id, index);
                assert_eq!(entry1, entry2);
            }
        }
    }

    fn gen_rlog_files(indexes: Vec<(u64, u64)>) -> Vec<RaftLogFile> {
        let mut files = vec![];
        for (first_index, last_index) in indexes {
            let mut test_rlog_file = RaftLogFile::default();
            test_rlog_file.first_index = first_index;
            test_rlog_file.last_index = last_index;
            files.push(test_rlog_file);
        }
        files
    }

    #[test]
    fn test_find_backed_up_rlog_files() {
        let tmp_dir = tempfile::tempdir().unwrap();
        let tmp_path = tmp_dir.path();
        defer!(fs::remove_dir_all(tmp_path).unwrap());
        let (_, rx) = tikv_util::mpsc::unbounded();
        let engine_id = 1999;
        let manifest = Manifest::open(tmp_path, AtomicU64::new(engine_id).into()).unwrap();
        let mut worker = Worker::new(
            tmp_path.to_path_buf(),
            rx,
            manifest,
            AtomicU32::new(0).into(),
        );
        for i in 100..103 {
            // peers
            let peer_id = i;
            let mut rlog_files = vec![];
            for j in 0..3 {
                let first_index = j * 1000 + 1;
                let last_index = (j + 1) * 1000;
                let mut raft_log_file = RaftLogFile::default();
                raft_log_file.set_first_index(first_index);
                raft_log_file.set_last_index(last_index);
                rlog_files.push(raft_log_file);
            }
            worker.adjust_backed_up_rlog_files(peer_id, 0, &rlog_files);
        }
        // vec![rlog files to backup, backed_up_files, remain_files]
        let cases = vec![
            (
                vec![(1500, 2000), (2001, 2500), (2501, 3000), (3001, 3200)],
                vec![(1001, 2000), (2001, 3000)],
                vec![(3001, 3200)],
            ),
            (vec![(2001, 3000)], vec![(2001, 3000)], vec![]),
            (
                vec![(3100, 3200), (3201, 3300)],
                vec![],
                vec![(3100, 3200), (3201, 3300)],
            ),
        ];

        for (i, (input, output1, output2)) in cases.into_iter().enumerate() {
            let files = gen_rlog_files(input);
            let (backed_up_files, remain_files) = worker.find_backed_up_rlog_files(100, &files);
            let expect_rlog_files = gen_rlog_files(output1);
            let expect_remain_files = gen_rlog_files(output2);
            assert_eq!(backed_up_files, expect_rlog_files, "case {}", i);
            assert_eq!(remain_files, expect_remain_files, "case {}", i);
        }

        worker.adjust_backed_up_rlog_files(100, 2100, &vec![]);
        let files = worker.backed_up_rlog_files.read().unwrap();
        let files = files.get(&100).unwrap();
        let expect_rlog_files = gen_rlog_files(vec![(2001, 3000)]);
        assert_eq!(files, &expect_rlog_files);
    }
}
