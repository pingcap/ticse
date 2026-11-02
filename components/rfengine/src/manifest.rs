// Copyright 2022 PingCAP, Inc.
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
    cmp::Ordering as CmpOrdering,
    collections::{HashMap, HashSet, VecDeque},
    fs,
    fs::{File, OpenOptions},
    io,
    ops::{Deref, DerefMut},
    os::unix::fs::{FileExt, MetadataExt},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use bytes::{Buf, BufMut};
use protobuf::Message;
use tikv_util::{error, info, warn};

use crate::{
    PeerMeta, TRUNCATE_ALL_INDEX,
    disk_budget::{BudgetError, DeviceCharge, MaintenanceLease, MaintenanceWindow},
    io_budget::IoRuntime,
    io_metadata::MetadataProjection,
    metrics::RFENGINE_RLOG_GC_SIZE,
    raft_log_file_name,
    reclamation::OwnerIoRegistry,
    utils::{filesystem_allocation_unit, parse_raft_log_file_name},
    writer::EPOCH_SNAPSHOT_LEN,
};

const REWRITE_DIFF: u32 = 10;

#[derive(Debug)]
pub(crate) struct Manifest {
    pub(crate) epoch_id: u32,
    pub(crate) delayed_epoches: u32,
    pub(crate) file_path: PathBuf,
    pub(crate) file: File,
    pub(crate) peers: HashMap<u64, PeerMetaFiles>,
    pub(crate) offset: u64,
    pub(crate) engine_id: Arc<AtomicU64>,
    first_epoch: u32,
    // Removing metadata is not proof of unlink. Keep failed or not-yet-dirsynced
    // physical paths until deletion is durable, including across later rewrites.
    pending_deletions: HashMap<(u64, u64, u64), u64>,
    orphan_scan_needed: bool,
    pub(crate) maintenance_window: Option<Arc<MaintenanceWindow>>,
    pub(crate) io_runtime: Option<Arc<IoRuntime>>,
    pub(crate) owner_io: Option<Arc<OwnerIoRegistry>>,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct EntryRange {
    pub(crate) start: u64, // inclusive
    pub(crate) end: u64,   // inclusive
}

impl EntryRange {
    pub(crate) fn new(start: u64, end: u64) -> Self {
        Self { start, end }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct PeerMetaFiles {
    pub(crate) meta: PeerMeta,
    pub(crate) files: VecDeque<PeerFile>,
}

impl Deref for PeerMetaFiles {
    type Target = PeerMeta;

    fn deref(&self) -> &Self::Target {
        &self.meta
    }
}

impl DerefMut for PeerMetaFiles {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.meta
    }
}

impl PeerMetaFiles {
    fn new(region_id: u64, keyspace_id: u32) -> Self {
        Self {
            meta: PeerMeta::new(region_id, keyspace_id),
            files: Default::default(),
        }
    }
}

#[derive(Debug, Default, Copy, Clone, PartialEq, Eq)]
pub struct PeerFile {
    pub first_index: u64,
    pub last_index: u64,
    pub last_term: u32,
    pub epoch_id: u32,
}

impl PeerFile {
    pub fn new(epoch_id: u32, first_index: u64, last_index: u64, last_term: u32) -> Self {
        Self {
            epoch_id,
            first_index,
            last_index,
            last_term,
        }
    }
}

impl From<&rfenginepb::RaftLogFile> for PeerFile {
    fn from(file: &rfenginepb::RaftLogFile) -> Self {
        Self {
            first_index: file.first_index,
            last_index: file.last_index,
            last_term: file.last_term,
            epoch_id: file.epoch_id,
        }
    }
}

impl Manifest {
    pub(crate) fn open(dir: &Path, engine_id: Arc<AtomicU64>) -> crate::Result<Self> {
        let file_path = manifest_path(dir);
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .read(true)
            .open(&file_path)?;
        let mut manifest = Self {
            epoch_id: 0,
            delayed_epoches: 0,
            engine_id,
            file_path,
            file,
            peers: HashMap::new(),
            offset: 0,
            first_epoch: 0,
            pending_deletions: HashMap::new(),
            orphan_scan_needed: true,
            maintenance_window: None,
            io_runtime: None,
            owner_io: None,
        };
        manifest.init()?;
        Ok(manifest)
    }

    fn init(&mut self) -> crate::Result<()> {
        let file_data_vec = fs::read(&self.file_path)?;
        let mut file_data = file_data_vec.as_slice();
        while file_data.len() > 8 {
            let checksum = file_data.get_u32_le();
            let length = file_data.get_u32_le() as usize;
            if file_data.len() < length {
                warn!("manifest file unexpected EOF");
                break;
            }
            let change_set_data = &file_data[..length];
            if crc32c::crc32c(change_set_data) != checksum {
                warn!("manifest file checksum mismatch");
                break;
            }
            self.offset += length as u64 + 8;
            let mut change_set = rfenginepb::ChangeSet::new();
            change_set.merge_from_bytes(change_set_data).unwrap();
            self.apply_change_set(&change_set)?;
            file_data = &file_data[length..];
        }
        self.truncate_all_files();
        // A previous MANIFEST rewrite may have removed the metadata of an
        // unlink that failed, or a crash may have left an uncommitted output.
        // The recovered durable MANIFEST is authoritative before writers start.
        if self.epoch_id > 0 {
            self.discover_orphan_rlog_files()?;
            self.orphan_scan_needed = false;
            self.retry_pending_deletions();
        }
        info!("init manifest epoch {}", self.epoch_id);
        Ok(())
    }

    pub(crate) fn handle_compaction(&mut self, cs: rfenginepb::ChangeSet) -> crate::Result<()> {
        let gc_peer_ids = cs
            .get_peers()
            .iter()
            .map(|peer_meta| peer_meta.peer_id)
            .collect::<Vec<_>>();
        let rewrite_needed = cs.epoch_id - self.first_epoch > REWRITE_DIFF;
        // A temporarily unavailable escrow must not advance the in-memory
        // MANIFEST epoch: the serialized compactor will retry this change set.
        let rewrite_lease = if rewrite_needed {
            if let Some(window) = &self.maintenance_window {
                window.retry_manifest_retirement()?;
                if let Some(runtime) = &self.io_runtime {
                    runtime.layout.refresh_space(&runtime.budget);
                }
                let lease = window.try_lease()?;
                // Project replacements and complete retained file wrappers;
                // adding old image + delta would double-count large state that
                // is replaced and spuriously exceed a valid rewrite escrow.
                let mut projection =
                    MetadataProjection::from_snapshot(self.peers.iter().map(|(&id, peer)| {
                        (
                            id,
                            peer.states
                                .iter()
                                .map(|(key, value)| (key.clone(), value.len() as u64)),
                            peer.files.len() as u64,
                        )
                    }))?;
                let projected = projection.project_lengths_and_fund(
                    cs.peers.iter().map(|peer| {
                        (
                            peer.peer_id,
                            peer.states.iter().map(|state| {
                                (
                                    bytes::Bytes::copy_from_slice(&state.key),
                                    state.value.len() as u64,
                                )
                            }),
                        )
                    }),
                    cs.peers
                        .iter()
                        .map(|peer| (peer.peer_id, peer.files.len() as u64)),
                    |_, next, _| Ok(next),
                )?;
                lease.check_write_bound(&[self.rewrite_charge(projected)?])?;
                Some(lease)
            } else {
                None
            }
        } else {
            None
        };
        self.apply_change_set(&cs)?;
        let engine_id = self.get_engine_id();
        if rewrite_needed {
            info!("{}: rewrite manifest epoch: {}", engine_id, self.epoch_id);
            self.rewrite(rewrite_lease)?;
            self.first_epoch = self.epoch_id;
        } else {
            info!("{}: append manifest epoch: {}", engine_id, self.epoch_id);
            self.persist_change_set(cs)?;
        }
        self.truncate_files(&gc_peer_ids);
        // An empty/new MANIFEST cannot yet identify the first compaction's
        // retained files. Reconcile after its first durable update instead.
        if self.orphan_scan_needed {
            match self.discover_orphan_rlog_files() {
                Ok(()) => {
                    self.orphan_scan_needed = false;
                    self.retry_pending_deletions();
                }
                Err(err) => error!(
                    "{} failed to scan orphan rlogs after compaction: {:?}",
                    engine_id, err
                ),
            }
        }
        self.publish_reclamation_facts();
        Ok(())
    }

    /// Retry retired paths even when no new business arrives. A pending unlink
    /// remains scoped to its affected peers and never becomes a reclaimed byte.
    pub(crate) fn refresh_reclamation_facts(&mut self) {
        if self.orphan_scan_needed && self.epoch_id > 0 {
            match self.discover_orphan_rlog_files() {
                Ok(()) => self.orphan_scan_needed = false,
                Err(error) => error!(
                    "{} failed to refresh orphan rlogs: {:?}",
                    self.get_engine_id(),
                    error
                ),
            }
        }
        self.retry_pending_deletions();
        self.publish_reclamation_facts();
    }

    pub(crate) fn publish_reclamation_facts(&self) {
        if let Some(owner_io) = &self.owner_io {
            owner_io.observe_manifest(
                self.epoch_id,
                !self.orphan_scan_needed,
                self.pending_deletions.keys().map(|path| path.0).collect(),
                self.peers
                    .get(&0)
                    .and_then(|peer| peer.states.get(crate::reclamation::DRAIN_OWNER_STATE_KEY))
                    .cloned(),
            );
        }
    }

    fn persist_change_set(&mut self, cs: rfenginepb::ChangeSet) -> io::Result<()> {
        self.offset = persist_change_set(&self.file, self.offset, &cs)?;
        Ok(())
    }

    fn apply_change_set(&mut self, cs: &rfenginepb::ChangeSet) -> crate::Result<()> {
        assert!(cs.epoch_id > self.epoch_id);
        self.epoch_id = cs.epoch_id;
        self.delayed_epoches = cs.delayed_epoches;
        if self.first_epoch == 0 {
            self.first_epoch = cs.epoch_id;
        }
        for peer_meta_pb in cs.get_peers() {
            let peer_meta = self.peers.entry(peer_meta_pb.peer_id).or_insert_with(|| {
                PeerMetaFiles::new(peer_meta_pb.region_id, peer_meta_pb.keyspace_id)
            });
            if peer_meta.truncated_idx < peer_meta_pb.truncated_index {
                peer_meta.truncated_idx = peer_meta_pb.truncated_index;
            }
            for state_pb in peer_meta_pb.get_states() {
                if state_pb.value.is_empty() {
                    peer_meta.remove_state(state_pb.get_key());
                } else {
                    peer_meta.set_state(state_pb.get_key(), state_pb.get_value());
                }
            }
            let pb_keyspace_id = peer_meta_pb.get_keyspace_id();
            if pb_keyspace_id > 0 {
                peer_meta.keyspace_id = pb_keyspace_id;
            } else if peer_meta.keyspace_id == 0 {
                peer_meta.keyspace_id = peer_meta.get_keyspace_id().unwrap_or_default();
            }
            for file in peer_meta_pb.get_files() {
                peer_meta.files.push_back(file.into());
            }
        }
        Ok(())
    }

    fn rewrite_charge(&self, bytes: u64) -> crate::Result<DeviceCharge> {
        let metadata = self.file.metadata()?;
        let parent = self.file_path.parent().unwrap().metadata()?;
        if metadata.dev() != parent.dev() {
            return Err(BudgetError::UnknownDevice(parent.dev()).into());
        }
        // File allocation rounding plus a metadata/directory allocation unit.
        // DMA alignment alone does not bound the filesystem's allocation size.
        let unit = filesystem_allocation_unit(&self.file)?;
        let bytes = bytes
            .checked_add(unit - 1)
            .map(|bytes| bytes / unit)
            .and_then(|blocks| blocks.checked_add(1))
            .and_then(|blocks| blocks.checked_mul(unit))
            .ok_or(BudgetError::Invalid("MANIFEST allocation size overflow"))?;
        Ok(DeviceCharge {
            device: metadata.dev(),
            bytes,
        })
    }

    fn rewrite(&mut self, mut lease: Option<MaintenanceLease>) -> crate::Result<()> {
        assert_eq!(self.maintenance_window.is_some(), lease.is_some());
        let dir = self.file_path.parent().unwrap();
        let tmp_path = self.file_path.with_extension("tmp");
        let change_set = self.to_change_set(false);
        if let Some(lease) = &mut lease {
            lease.check_write_bound(&[
                self.rewrite_charge(u64::from(change_set.compute_size()) + 8)?
            ])?;
            lease.begin_io();
        }
        let tmp_file = File::create(&tmp_path)?;
        self.offset = persist_change_set(&tmp_file, 0, &change_set)?;
        fs::rename(&tmp_path, &self.file_path)?;
        let replacement = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&self.file_path)?;
        let previous = std::mem::replace(&mut self.file, replacement);
        if let Some(mut lease) = lease {
            lease.complete_io();
            lease.retire_manifest(previous, dir)?;
        } else {
            drop(previous);
            file_system::sync_dir(dir)?;
        }
        Ok(())
    }

    pub(crate) fn to_change_set(&self, exclude_tombstone: bool) -> rfenginepb::ChangeSet {
        let mut cs = rfenginepb::ChangeSet::default();
        cs.epoch_id = self.epoch_id;
        cs.delayed_epoches = self.delayed_epoches;
        for (&peer_id, peer_meta) in &self.peers {
            if exclude_tombstone && peer_meta.truncated_idx == TRUNCATE_ALL_INDEX {
                continue;
            }
            let mut meta_pb = rfenginepb::PeerMeta::new();
            meta_pb.set_peer_id(peer_id);
            meta_pb.set_region_id(peer_meta.region_id);
            meta_pb.set_truncated_index(peer_meta.truncated_idx);
            meta_pb.set_keyspace_id(peer_meta.keyspace_id);
            for (key, val) in &peer_meta.states {
                let mut state = rfenginepb::PeerState::new();
                state.set_key(key.to_vec());
                state.set_value(val.to_vec());
                meta_pb.mut_states().push(state);
            }
            for file in &peer_meta.files {
                let mut raft_log_file = rfenginepb::RaftLogFile::default();
                raft_log_file.set_first_index(file.first_index);
                raft_log_file.set_last_index(file.last_index);
                raft_log_file.set_last_term(file.last_term);
                raft_log_file.set_epoch_id(file.epoch_id);
                meta_pb.mut_files().push(raft_log_file);
            }
            cs.mut_peers().push(meta_pb);
        }
        cs
    }

    fn truncate_all_files(&mut self) {
        let peer_ids = self.peers.keys().copied().collect::<Vec<_>>();
        self.truncate_files(&peer_ids);
    }

    fn truncate_files(&mut self, peer_ids: &[u64]) {
        for &peer_id in peer_ids {
            let Some(peer_meta) = self.peers.get_mut(&peer_id) else {
                continue;
            };
            let obsolete_files = take_obsolete_rlog_files(peer_meta);
            if obsolete_files.is_empty() {
                continue;
            }
            for file in &obsolete_files.local_files {
                self.pending_deletions
                    .entry((peer_id, file.first_index, file.last_index))
                    .or_default();
            }
            info!("{}:{} pruned obsolete rlog metadata", self.engine_id.load(Ordering::SeqCst), peer_meta.region_id;
                "metadata-count" => obsolete_files.metadata_count,
                "pending-local-files" => obsolete_files.local_files.len(),
                "truncated-index" => peer_meta.truncated_idx);
        }
        self.retry_pending_deletions();
    }

    fn discover_orphan_rlog_files(&mut self) -> io::Result<()> {
        let retained: HashSet<_> = self
            .peers
            .iter()
            .flat_map(|(&peer, meta)| {
                meta.files
                    .iter()
                    .map(move |file| (peer, file.first_index, file.last_index))
            })
            .collect();
        for entry in fs::read_dir(self.file_path.parent().unwrap())? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(id) = name.to_str().and_then(parse_raft_log_file_name) else {
                continue;
            };
            if !retained.contains(&id) {
                self.pending_deletions.entry(id).or_default();
            }
        }
        Ok(())
    }

    fn retry_pending_deletions(&mut self) {
        self.retry_pending_deletions_with_sync(|dir| file_system::sync_dir(dir));
    }

    fn retry_pending_deletions_with_sync(
        &mut self,
        sync_dir: impl FnOnce(&Path) -> io::Result<()>,
    ) {
        if self.pending_deletions.is_empty() {
            return;
        }
        let dir = self.file_path.parent().unwrap();
        let engine_id = self.engine_id.load(Ordering::SeqCst);
        // A retried compaction may have started retaining the same path again.
        // Build one set per affected peer rather than scanning its file list for
        // every pending path (a pressured peer can retain many rlog files).
        let affected: HashSet<_> = self.pending_deletions.keys().map(|id| id.0).collect();
        let retained: HashSet<_> = self
            .peers
            .iter()
            .filter(|(peer, _)| affected.contains(*peer))
            .flat_map(|(&peer, meta)| {
                meta.files
                    .iter()
                    .map(move |file| (peer, file.first_index, file.last_index))
            })
            .collect();
        let mut unlinked = Vec::new();
        for (&id, recorded_size) in &mut self.pending_deletions {
            if retained.contains(&id) {
                continue;
            }
            let filename = raft_log_file_name(dir, id.0, id.1, id.2);
            let size = match fs::metadata(&filename) {
                Ok(metadata) => metadata.len(),
                Err(err) if err.kind() == io::ErrorKind::NotFound => {
                    unlinked.push(id);
                    continue;
                }
                Err(err) => {
                    error!(
                        "{}:{} failed to stat pending obsolete rlog {:?}: {:?}",
                        engine_id, id.0, filename, err
                    );
                    RFENGINE_RLOG_GC_SIZE
                        .with_label_values(&["error"])
                        .observe(0.0);
                    continue;
                }
            };
            match fs::remove_file(&filename) {
                Ok(()) => {
                    *recorded_size = size;
                    unlinked.push(id);
                }
                Err(err) if err.kind() == io::ErrorKind::NotFound => unlinked.push(id),
                Err(err) => {
                    error!(
                        "{}:{} failed to unlink obsolete rlog {:?}: {:?}",
                        engine_id, id.0, filename, err
                    );
                    RFENGINE_RLOG_GC_SIZE
                        .with_label_values(&["error"])
                        .observe(size as f64);
                }
            }
        }
        if unlinked.is_empty() {
            return;
        }
        // Keep even successfully unlinked paths pending when directory sync
        // fails. A later retry can fsync their absence after NotFound.
        if let Err(err) = sync_dir(dir) {
            error!(
                "{} failed to sync obsolete rlog deletion directory {:?}: {:?}",
                engine_id, dir, err
            );
            return;
        }
        for id in unlinked {
            let size = self.pending_deletions.remove(&id).unwrap();
            RFENGINE_RLOG_GC_SIZE
                .with_label_values(&["success"])
                .observe(size as f64);
        }
    }

    pub(crate) fn peer_rlog_files(&self) -> HashMap<u64, VecDeque<PeerFile>> {
        self.peers
            .iter()
            .map(|(&peer_id, meta_files)| (peer_id, meta_files.files.clone()))
            .collect()
    }

    pub(crate) fn get_engine_id(&self) -> u64 {
        self.engine_id.load(Ordering::SeqCst)
    }

    /// The epoch of next snapshot.
    pub(crate) fn next_snapshot_epoch(epoch_id: u32) -> u32 {
        epoch_id.saturating_add(EPOCH_SNAPSHOT_LEN - 1) / EPOCH_SNAPSHOT_LEN * EPOCH_SNAPSHOT_LEN
    }
}

pub(crate) fn manifest_path(dir: &Path) -> PathBuf {
    dir.join("MANIFEST")
}

pub(crate) fn persist_change_set(
    file: &File,
    mut offset: u64,
    cs: &rfenginepb::ChangeSet,
) -> io::Result<u64> {
    let buf = cs.write_to_bytes().unwrap();
    if buf.is_empty() {
        return Ok(0);
    }
    let mut header_buf = Vec::with_capacity(8);
    header_buf.put_u32_le(crc32c::crc32c(&buf));
    header_buf.put_u32_le(buf.len() as u32);
    file.write_all_at(&header_buf, offset)?;
    offset += 8;
    file.write_all_at(&buf, offset)?;
    offset += buf.len() as u64;
    file.sync_data()?;
    Ok(offset)
}

/// Generates a read plan for fetching Raft log entries within the range `[low,
/// high)`.
///
/// Given a list of rlog files and a desired entry range, this function returns
/// a sequence of `(EntryRange, PeerFile)` pairs that describe which portion of
/// the range should be read from which file.
pub(crate) fn generate_rlog_read_plan(
    rlog_files: &VecDeque<PeerFile>,
    low: u64,  // inclusive
    high: u64, // exclusive
) -> crate::Result<Vec<(EntryRange, PeerFile)>> {
    let ranges = range_to_rlog_mapping(rlog_files);
    let mut plan = vec![];
    let mut current = low;
    for (range, file) in ranges {
        if range.end < current {
            continue; // the range is too small, move on
        }

        if range.start > current {
            return Err(crate::Error::EntriesUnavailable); // unexpected gap
        }

        // At this point, we know: range.start <= current <= range.end
        let end = range.end.min(high - 1);
        plan.push((EntryRange::new(current, end), file));
        current = end + 1;
        if current >= high {
            return Ok(plan);
        }
    }
    Err(crate::Error::EntriesUnavailable)
}

/// Builds a mapping of non-overlapping, continuous entry ranges to their
/// corresponding `PeerFile`.
///
/// The semantics of the function are identical with `RaftLogs::append`
/// - If a log gap is detected, all previous entries are dropped.
/// - If an overlap occurs, newer entries overwrite the older ones.
pub(crate) fn range_to_rlog_mapping(files: &VecDeque<PeerFile>) -> Vec<(EntryRange, PeerFile)> {
    range_to_rlog_mapping_indexes(files)
        .into_iter()
        .map(|(range, index)| (range, files[index]))
        .collect()
}

fn range_to_rlog_mapping_indexes(files: &VecDeque<PeerFile>) -> Vec<(EntryRange, usize)> {
    let mut stack: Vec<(EntryRange, usize)> = Vec::with_capacity(files.len());
    for (index, file) in files.iter().enumerate() {
        if let Some((r, _)) = stack.last() {
            let next_index = r.end + 1;
            let incoming_index = file.first_index;
            match incoming_index.cmp(&next_index) {
                CmpOrdering::Greater => {
                    // There is gap between existing logs and next log, clear all.
                    stack.clear();
                }
                CmpOrdering::Less => {
                    while let Some((EntryRange { start, .. }, file_index)) = stack.pop() {
                        if start < incoming_index {
                            stack.push((EntryRange::new(start, incoming_index - 1), file_index));
                            break;
                        }
                    }
                }
                CmpOrdering::Equal => {}
            }
        }
        stack.push((EntryRange::new(file.first_index, file.last_index), index));
    }
    stack
}

#[derive(Default)]
struct ObsoleteRlogFiles {
    metadata_count: usize,
    local_files: Vec<PeerFile>,
}

impl ObsoleteRlogFiles {
    fn is_empty(&self) -> bool {
        self.metadata_count == 0
    }
}

fn take_obsolete_rlog_files(peer_meta: &mut PeerMetaFiles) -> ObsoleteRlogFiles {
    if let Some(obsolete_files) = take_obsolete_sequential_rlog_files(peer_meta) {
        return obsolete_files;
    }

    let effective_last_indexes = effective_rlog_file_last_indexes(&peer_meta.files);
    let truncated_idx = peer_meta.truncated_idx;
    if !effective_last_indexes.iter().any(|last_index| {
        last_index
            .map(|last_index| last_index <= truncated_idx)
            .unwrap_or(true)
    }) {
        return ObsoleteRlogFiles::default();
    }

    let mut retained_paths = HashSet::with_capacity(peer_meta.files.len());
    let mut obsolete_files = Vec::with_capacity(peer_meta.files.len());
    let mut index = 0;
    peer_meta.files.retain(|file| {
        let obsolete = effective_last_indexes[index]
            .map(|last_index| last_index <= truncated_idx)
            .unwrap_or(true);
        index += 1;
        if obsolete {
            obsolete_files.push(*file);
        } else {
            retained_paths.insert((file.first_index, file.last_index));
        }
        !obsolete
    });
    let local_files = obsolete_files
        .iter()
        .copied()
        .filter(|file| !retained_paths.contains(&(file.first_index, file.last_index)))
        .collect();
    ObsoleteRlogFiles {
        metadata_count: obsolete_files.len(),
        local_files,
    }
}

fn take_obsolete_sequential_rlog_files(peer_meta: &mut PeerMetaFiles) -> Option<ObsoleteRlogFiles> {
    if !is_sequential_rlog_files(&peer_meta.files) {
        return None;
    }

    let mut local_files = Vec::new();
    while peer_meta
        .files
        .front()
        .is_some_and(|file| file.last_index <= peer_meta.truncated_idx)
    {
        local_files.push(peer_meta.files.pop_front().unwrap());
    }
    Some(ObsoleteRlogFiles {
        metadata_count: local_files.len(),
        local_files,
    })
}

fn is_sequential_rlog_files(files: &VecDeque<PeerFile>) -> bool {
    let mut files = files.iter();
    let Some(mut previous_file) = files.next() else {
        return true;
    };
    for file in files {
        match previous_file.last_index.checked_add(1) {
            Some(next_index) if next_index == file.first_index => {}
            _ => return false,
        }
        previous_file = file;
    }
    true
}

fn effective_rlog_file_last_indexes(files: &VecDeque<PeerFile>) -> Vec<Option<u64>> {
    let mut last_indexes = vec![None; files.len()];
    for (range, index) in range_to_rlog_mapping_indexes(files) {
        last_indexes[index] = Some(range.end);
    }
    last_indexes
}

/// Returns the `PeerFile` that contains the Raft entry at index `idx`.
///
/// Traverses from newest to oldest, respecting semantics that newer rlog files
/// overwrite older ones.
pub(crate) fn rlog_by_entry_index(files: &VecDeque<PeerFile>, idx: u64) -> Option<PeerFile> {
    let mut next_start_index = None;
    for file in files.iter().rev() {
        if next_start_index.is_some_and(|n| file.last_index + 1 < n) {
            // If a gap exists between this file and the previously seen (newer)
            // file, entries from this and all older files are considered
            // invalid. This matches the semantics of `range_to_rlog_mapping`.
            return None;
        }

        if file.last_index < idx {
            return None;
        }
        if file.first_index <= idx {
            return Some(*file);
        }

        next_start_index = Some(file.first_index);
    }
    None
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, atomic::AtomicU64};

    use super::*;

    fn new_rlog_file(
        epoch_id: u32,
        first_index: u64,
        last_index: u64,
        last_term: u32,
    ) -> rfenginepb::RaftLogFile {
        let mut file = rfenginepb::RaftLogFile::default();
        file.set_epoch_id(epoch_id);
        file.set_first_index(first_index);
        file.set_last_index(last_index);
        file.set_last_term(last_term);
        file
    }

    fn write_rlog_file(dir: &Path, peer_id: u64, first_index: u64, last_index: u64) {
        fs::write(
            raft_log_file_name(dir, peer_id, first_index, last_index),
            b"rlog",
        )
        .unwrap();
    }

    fn take_obsolete_for_test(
        files: &[PeerFile],
        truncated_idx: u64,
    ) -> (Vec<PeerFile>, Vec<PeerFile>) {
        let mut peer = PeerMetaFiles::new(1, 0);
        peer.truncated_idx = truncated_idx;
        peer.files = files.iter().copied().collect();
        let obsolete_files = take_obsolete_rlog_files(&mut peer);
        let retained_files = peer.files.iter().copied().collect();
        (obsolete_files.local_files, retained_files)
    }

    #[test]
    fn test_idle_refresh_retries_failed_initial_orphan_scan() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("data");
        let unavailable = root.path().join("unavailable");
        fs::create_dir(&dir).unwrap();
        let mut manifest = Manifest::open(&dir, Arc::new(AtomicU64::new(1))).unwrap();
        let registry = Arc::new(OwnerIoRegistry::new());
        let owner = registry.register_at(uuid::Uuid::new_v4(), 7, 1).unwrap();
        let barrier = owner.capture_barrier().unwrap();
        manifest.owner_io = Some(registry.clone());
        write_rlog_file(&dir, 7, 1, 10);

        // The open MANIFEST can persist its first update, but the following
        // directory scan fails. Unknown orphan debt must withhold the proof.
        fs::rename(&dir, &unavailable).unwrap();
        let mut cs = rfenginepb::ChangeSet::default();
        cs.epoch_id = 1;
        manifest.handle_compaction(cs).unwrap();
        assert!(manifest.orphan_scan_needed);
        assert!(!registry.backing_retired(&barrier));

        // An idle refresh discovers and retires the orphan without another
        // MANIFEST update or seal round.
        fs::rename(&unavailable, &dir).unwrap();
        manifest.refresh_reclamation_facts();
        assert!(!manifest.orphan_scan_needed);
        assert!(!raft_log_file_name(&dir, 7, 1, 10).exists());
        assert!(registry.backing_retired(&barrier));
    }

    #[test]
    fn test_failed_rlog_unlink_retries_after_metadata_pruning() {
        let dir = tempfile::tempdir().unwrap();
        let mut manifest = Manifest::open(dir.path(), Arc::new(AtomicU64::new(1))).unwrap();
        let registry = Arc::new(OwnerIoRegistry::new());
        let owner = registry.register_at(uuid::Uuid::new_v4(), 7, 1).unwrap();
        let barrier = owner.capture_barrier().unwrap();
        manifest.owner_io = Some(registry.clone());
        let id = (7, 1, 10);
        let path = raft_log_file_name(dir.path(), id.0, id.1, id.2);
        // A directory at the exact path deterministically makes unlink fail,
        // without global failpoints or permission assumptions under root.
        fs::create_dir(&path).unwrap();
        let mut cs = rfenginepb::ChangeSet::default();
        cs.epoch_id = 1;
        let mut peer = rfenginepb::PeerMeta::default();
        peer.peer_id = id.0;
        peer.truncated_index = id.2;
        peer.mut_files().push(new_rlog_file(1, id.1, id.2, 1));
        cs.mut_peers().push(peer);
        manifest.handle_compaction(cs).unwrap();
        assert!(manifest.peers[&id.0].files.is_empty());
        assert!(manifest.pending_deletions.contains_key(&id));
        assert!(path.exists());
        assert!(
            !registry.backing_retired(&barrier),
            "metadata pruning is not a physical retirement proof"
        );
        fs::remove_dir(&path).unwrap();
        fs::write(&path, b"obsolete").unwrap();
        manifest.refresh_reclamation_facts();
        assert!(manifest.pending_deletions.is_empty());
        assert!(!path.exists());
        assert!(registry.backing_retired(&barrier));
    }

    #[test]
    fn test_rlog_unlink_is_pending_until_directory_sync_succeeds() {
        let dir = tempfile::tempdir().unwrap();
        let mut manifest = Manifest::open(dir.path(), Arc::new(AtomicU64::new(1))).unwrap();
        let id = (7, 1, 10);
        let path = raft_log_file_name(dir.path(), id.0, id.1, id.2);
        fs::write(&path, b"obsolete").unwrap();
        manifest.pending_deletions.insert(id, 0);
        manifest.retry_pending_deletions_with_sync(|_| {
            Err(io::Error::other("injected directory sync failure"))
        });
        assert!(!path.exists());
        assert_eq!(manifest.pending_deletions[&id], 8);
        // NotFound is still pending until absence has a durable directory sync.
        manifest.retry_pending_deletions_with_sync(|_| Err(io::Error::other("still unavailable")));
        assert!(manifest.pending_deletions.contains_key(&id));
        manifest.retry_pending_deletions();
        assert!(manifest.pending_deletions.is_empty());
    }

    #[test]
    fn test_pending_rlog_deletion_rechecks_reused_retained_path() {
        let dir = tempfile::tempdir().unwrap();
        let mut manifest = Manifest::open(dir.path(), Arc::new(AtomicU64::new(1))).unwrap();
        let id = (7, 1, 10);
        let path = raft_log_file_name(dir.path(), id.0, id.1, id.2);
        fs::write(&path, b"retained again").unwrap();
        let mut peer = PeerMetaFiles::new(7, 0);
        peer.files.push_back(PeerFile::new(2, id.1, id.2, 2));
        manifest.peers.insert(id.0, peer);
        manifest.pending_deletions.insert(id, 0);
        manifest
            .retry_pending_deletions_with_sync(|_| panic!("retained path must not be unlinked"));
        assert!(path.exists());
        assert!(manifest.pending_deletions.contains_key(&id));
        manifest.peers.get_mut(&id.0).unwrap().truncated_idx = id.2;
        manifest.truncate_files(&[id.0]);
        assert!(!path.exists());
        assert!(manifest.pending_deletions.is_empty());
    }

    #[test]
    fn test_restart_rediscovers_failed_unlink_after_manifest_rewrite() {
        let dir = tempfile::tempdir().unwrap();
        let id = (7, 1, 10);
        let path = raft_log_file_name(dir.path(), id.0, id.1, id.2);
        {
            let mut manifest = Manifest::open(dir.path(), Arc::new(AtomicU64::new(1))).unwrap();
            let mut cs = rfenginepb::ChangeSet::default();
            cs.epoch_id = 1;
            manifest.handle_compaction(cs).unwrap();
            fs::create_dir(&path).unwrap();
            manifest.pending_deletions.insert(id, 0);
            manifest.retry_pending_deletions();
            assert!(manifest.pending_deletions.contains_key(&id));
            // Its metadata no longer exists in the durable full MANIFEST.
            manifest.rewrite(None).unwrap();
        }
        let mut recovered = Manifest::open(dir.path(), Arc::new(AtomicU64::new(1))).unwrap();
        assert!(recovered.pending_deletions.contains_key(&id));
        fs::remove_dir(&path).unwrap();
        fs::write(&path, b"obsolete").unwrap();
        recovered.retry_pending_deletions();
        assert!(recovered.pending_deletions.is_empty());
        assert!(!path.exists());
    }

    #[test]
    fn test_orphan_scan_preserves_retained_and_noncanonical_files() {
        let dir = tempfile::tempdir().unwrap();
        let mut manifest = Manifest::open(dir.path(), Arc::new(AtomicU64::new(1))).unwrap();
        let retained = raft_log_file_name(dir.path(), 7, 11, 20);
        let orphan = raft_log_file_name(dir.path(), 7, 1, 10);
        fs::write(&retained, b"retained").unwrap();
        fs::write(&orphan, b"orphan").unwrap();
        let other = dir.path().join("keep.rlog");
        fs::write(&other, b"unknown").unwrap();
        let mut cs = rfenginepb::ChangeSet::default();
        cs.epoch_id = 1;
        let mut peer = rfenginepb::PeerMeta::default();
        peer.peer_id = 7;
        peer.mut_files().push(new_rlog_file(1, 11, 20, 1));
        cs.mut_peers().push(peer);
        manifest.handle_compaction(cs).unwrap();
        assert!(retained.exists());
        assert!(other.exists());
        assert!(!orphan.exists());
        assert!(manifest.pending_deletions.is_empty());
    }

    #[test]
    fn test_manifest_rewrite_reuses_prepaid_window_only_after_retirement_sample() {
        use crate::disk_budget::{DeviceLimit, DiskBudget};
        let dir = tempfile::tempdir().unwrap();
        let device = dir.path().metadata().unwrap().dev();
        let probe = File::create(dir.path().join("allocation-probe")).unwrap();
        let unit = filesystem_allocation_unit(&probe).unwrap();
        let window_bytes = unit.checked_mul(8).unwrap();
        let free_bytes = window_bytes.checked_mul(4).unwrap() + 100;
        let budget = DiskBudget::new(&[DeviceLimit {
            device,
            minimum_free: 100,
        }])
        .unwrap();
        assert!(budget.finish_sample(budget.begin_sample(), &[Some(free_bytes)]));
        let window = budget
            .reserve_maintenance_window(
                &[DeviceCharge {
                    device,
                    bytes: window_bytes,
                }],
                0,
            )
            .unwrap();
        let mut manifest = Manifest::open(dir.path(), Arc::new(AtomicU64::new(1))).unwrap();
        manifest.maintenance_window = Some(window.clone());
        let mut initial = rfenginepb::ChangeSet::default();
        initial.epoch_id = 1;
        manifest.handle_compaction(initial).unwrap();
        let mut rewrite = rfenginepb::ChangeSet::default();
        rewrite.epoch_id = 12;
        manifest.handle_compaction(rewrite).unwrap();
        window.try_lease().unwrap_err();
        let mut next = rfenginepb::ChangeSet::default();
        next.epoch_id = 23;
        manifest.handle_compaction(next.clone()).unwrap_err();
        assert_eq!(
            manifest.epoch_id, 12,
            "temporary escrow unavailability must not advance epoch"
        );
        assert!(budget.finish_sample(budget.begin_sample(), &[Some(free_bytes)]));
        assert_eq!(
            budget.available_bytes(device).unwrap(),
            free_bytes - window_bytes
        );
        manifest.handle_compaction(next).unwrap();
        assert_eq!(manifest.epoch_id, 23);
    }

    #[test]
    fn test_next_snapshot_epoch() {
        assert_eq!(Manifest::next_snapshot_epoch(0), 0);
        assert_eq!(Manifest::next_snapshot_epoch(1), 8);
        assert_eq!(Manifest::next_snapshot_epoch(3), 8);
        assert_eq!(Manifest::next_snapshot_epoch(4), 8);
        assert_eq!(Manifest::next_snapshot_epoch(7), 8);
        assert_eq!(Manifest::next_snapshot_epoch(8), 8);
        assert_eq!(Manifest::next_snapshot_epoch(9), 16);
        assert_eq!(Manifest::next_snapshot_epoch(u32::MAX), 0xffff_fff8);
    }

    #[test]
    fn test_get_rlog_by_entry_index() {
        let files = VecDeque::from(vec![
            PeerFile::new(1, 1, 5, 0),    // discarded due to gap
            PeerFile::new(2, 8, 9, 0),    // actual mapped range: 8–9
            PeerFile::new(3, 10, 100, 0), // actual mapped range: 10–29
            PeerFile::new(4, 30, 90, 0),  // actual mapped range: 30–49
            PeerFile::new(5, 50, 70, 0),  // actual mapped range: 50–70
        ]);

        let mapping = range_to_rlog_mapping(&files);
        assert_eq!(mapping.len(), 4);
        assert_eq!(mapping[0].0, EntryRange::new(8, 9));
        assert_eq!(mapping[0].1.epoch_id, 2);
        assert_eq!(mapping[1].0, EntryRange::new(10, 29));
        assert_eq!(mapping[1].1.epoch_id, 3);
        assert_eq!(mapping[2].0, EntryRange::new(30, 49));
        assert_eq!(mapping[2].1.epoch_id, 4);
        assert_eq!(mapping[3].0, EntryRange::new(50, 70));
        assert_eq!(mapping[3].1.epoch_id, 5);

        for (range, file) in mapping.iter() {
            for i in range.start..=range.end {
                let entry = rlog_by_entry_index(&files, i);
                assert!(entry.is_some(), "index {}", i);
                assert_eq!(entry.unwrap(), *file, "index {}", i);
            }
        }
        assert!(rlog_by_entry_index(&files, 1).is_none());
        assert!(rlog_by_entry_index(&files, 7).is_none());
        assert!(rlog_by_entry_index(&files, 71).is_none());
        assert!(rlog_by_entry_index(&files, 100).is_none());
    }

    #[test]
    fn test_generate_rlog_read_plan() {
        let files = VecDeque::from(vec![
            PeerFile::new(1, 1, 5, 0),    // discarded due to gap
            PeerFile::new(2, 10, 100, 0), // 10–29
            PeerFile::new(3, 30, 90, 0),  // 30–49
            PeerFile::new(4, 50, 70, 0),  // 50–70
        ]);

        for (desc, low, high, expected) in [
            ("first range", 12, 15, Some(vec![(12, 14, 2)])),
            ("last range", 69, 71, Some(vec![(69, 70, 4)])),
            ("two files", 28, 32, Some(vec![(28, 29, 2), (30, 31, 3)])),
            ("gap before start", 2, 5, None),
            ("gap at beginning", 1, 11, None),
            ("end out of range", 69, 75, None),
            (
                "full span",
                10,
                71,
                Some(vec![(10, 29, 2), (30, 49, 3), (50, 70, 4)]),
            ),
        ] {
            let result = generate_rlog_read_plan(&files, low, high);
            match expected {
                Some(ranges) => {
                    let actual: Vec<_> = result
                        .unwrap()
                        .iter()
                        .map(|(r, pf)| (r.start, r.end, pf.epoch_id))
                        .collect();
                    assert_eq!(actual, ranges, "{}", desc);
                }
                None => {
                    result.expect_err(desc);
                }
            }
        }
    }

    #[test]
    fn test_take_obsolete_rlog_files_respects_truncation_and_overwrite() {
        let old_file = PeerFile::new(1, 1, 100, 1);
        let overwritten_file = PeerFile::new(2, 30, 40, 2);
        let tail_file = PeerFile::new(3, 41, 60, 3);
        let files = [old_file, overwritten_file, tail_file];

        assert_eq!(
            take_obsolete_for_test(&files, 0),
            (vec![], vec![old_file, overwritten_file, tail_file])
        );
        assert_eq!(
            take_obsolete_for_test(&files, 35),
            (vec![old_file], vec![overwritten_file, tail_file])
        );
        assert_eq!(
            take_obsolete_for_test(&files, 40),
            (vec![old_file, overwritten_file], vec![tail_file])
        );
        assert_eq!(
            take_obsolete_for_test(&files, 60),
            (vec![old_file, overwritten_file, tail_file], vec![])
        );
    }

    #[test]
    fn test_take_obsolete_rlog_files_truncates_sequential_head() {
        let compacted_file_1 = PeerFile::new(1, 1, 10, 1);
        let compacted_file_2 = PeerFile::new(2, 11, 20, 2);
        let live_file = PeerFile::new(3, 21, 30, 3);
        let files = [compacted_file_1, compacted_file_2, live_file];
        let sequential_files = VecDeque::from(vec![compacted_file_1, compacted_file_2, live_file]);

        assert!(is_sequential_rlog_files(&sequential_files));
        assert_eq!(
            take_obsolete_for_test(&files, 20),
            (vec![compacted_file_1, compacted_file_2], vec![live_file])
        );
        assert_eq!(
            take_obsolete_for_test(&files, 0),
            (vec![], vec![compacted_file_1, compacted_file_2, live_file])
        );
    }

    #[test]
    fn test_truncate_files_removes_obsolete_non_front_rlogs() {
        let tmp_dir = tempfile::tempdir().unwrap();
        let tmp_path = tmp_dir.path();
        let peer_id = 2323539997;
        let region_id = 2072768736;
        let files = [
            (1838, 489, 489, 4267),
            (1839, 490, 490, 4270),
            (1842, 491, 491, 4280),
            (2076, 468, 469, 4625),
            (2077, 470, 470, 4626),
            (2107, 472, 473, 4629),
            (2120, 474, 474, 4630),
            (2123, 475, 475, 4631),
            (2131, 477, 477, 4633),
            (2133, 478, 478, 4634),
            (2136, 479, 479, 4635),
            (2137, 480, 480, 4636),
            (2143, 482, 482, 4638),
            (2146, 483, 483, 4639),
            (2148, 484, 484, 4640),
            (2150, 485, 485, 4641),
            (2158, 487, 487, 4643),
            (2161, 488, 488, 4644),
            (2166, 489, 489, 4645),
        ];

        let mut peer = rfenginepb::PeerMeta::new();
        peer.set_peer_id(peer_id);
        peer.set_region_id(region_id);
        peer.set_truncated_index(488);
        for (epoch_id, first_index, last_index, last_term) in files {
            let file = new_rlog_file(epoch_id, first_index, last_index, last_term);
            if first_index != 470 {
                fs::write(
                    raft_log_file_name(tmp_path, peer_id, first_index, last_index),
                    b"rlog",
                )
                .unwrap();
            }
            peer.mut_files().push(file);
        }

        let mut change_set = rfenginepb::ChangeSet::new();
        change_set.set_epoch_id(1);
        change_set.mut_peers().push(peer);
        let mut manifest = Manifest::open(tmp_path, Arc::new(AtomicU64::new(999))).unwrap();
        manifest.handle_compaction(change_set).unwrap();

        let retained_files = manifest
            .peers
            .get(&peer_id)
            .unwrap()
            .files
            .iter()
            .copied()
            .collect::<Vec<_>>();
        assert_eq!(retained_files, vec![PeerFile::new(2166, 489, 489, 4645)]);
        assert!(raft_log_file_name(tmp_path, peer_id, 489, 489).exists());
        assert!(!raft_log_file_name(tmp_path, peer_id, 488, 488).exists());
        assert!(!raft_log_file_name(tmp_path, peer_id, 470, 470).exists());
    }

    #[test]
    fn test_truncate_files_keeps_path_referenced_by_retained_metadata() {
        let tmp_dir = tempfile::tempdir().unwrap();
        let tmp_path = tmp_dir.path();
        let peer_id = 1;
        let shared_file = PeerFile::new(1, 10, 20, 1);
        let rewritten_file = PeerFile::new(2, 10, 20, 2);

        let mut peer = PeerMetaFiles::new(peer_id, 0);
        peer.truncated_idx = 9;
        peer.files = VecDeque::from([shared_file, rewritten_file]);

        let mut manifest = Manifest::open(tmp_path, Arc::new(AtomicU64::new(999))).unwrap();
        manifest.peers.insert(peer_id, peer);
        write_rlog_file(
            tmp_path,
            peer_id,
            shared_file.first_index,
            shared_file.last_index,
        );

        manifest.truncate_files(&[peer_id]);

        let retained_files = manifest
            .peers
            .get(&peer_id)
            .unwrap()
            .files
            .iter()
            .copied()
            .collect::<Vec<_>>();
        assert_eq!(retained_files, vec![rewritten_file]);
        assert!(raft_log_file_name(tmp_path, peer_id, 10, 20).exists());
    }

    #[test]
    fn test_truncate_files_limits_work_to_selected_peers() {
        let tmp_dir = tempfile::tempdir().unwrap();
        let tmp_path = tmp_dir.path();
        let touched_peer_id = 1;
        let untouched_peer_id = 2;
        let obsolete_file = PeerFile::new(1, 1, 10, 1);
        let live_file = PeerFile::new(2, 11, 11, 2);

        let mut manifest = Manifest::open(tmp_path, Arc::new(AtomicU64::new(999))).unwrap();
        for peer_id in [touched_peer_id, untouched_peer_id] {
            let mut peer = PeerMetaFiles::new(peer_id, 0);
            peer.truncated_idx = 10;
            peer.files = VecDeque::from([obsolete_file, live_file]);
            manifest.peers.insert(peer_id, peer);
            write_rlog_file(
                tmp_path,
                peer_id,
                obsolete_file.first_index,
                obsolete_file.last_index,
            );
            write_rlog_file(
                tmp_path,
                peer_id,
                live_file.first_index,
                live_file.last_index,
            );
        }

        manifest.truncate_files(&[touched_peer_id]);

        let touched_files = manifest
            .peers
            .get(&touched_peer_id)
            .unwrap()
            .files
            .iter()
            .copied()
            .collect::<Vec<_>>();
        assert_eq!(touched_files, vec![live_file]);
        assert!(!raft_log_file_name(tmp_path, touched_peer_id, 1, 10).exists());
        assert!(raft_log_file_name(tmp_path, touched_peer_id, 11, 11).exists());

        let untouched_files = manifest
            .peers
            .get(&untouched_peer_id)
            .unwrap()
            .files
            .iter()
            .copied()
            .collect::<Vec<_>>();
        assert_eq!(untouched_files, vec![obsolete_file, live_file]);
        assert!(raft_log_file_name(tmp_path, untouched_peer_id, 1, 10).exists());
        assert!(raft_log_file_name(tmp_path, untouched_peer_id, 11, 11).exists());

        manifest.truncate_all_files();

        let untouched_files = manifest
            .peers
            .get(&untouched_peer_id)
            .unwrap()
            .files
            .iter()
            .copied()
            .collect::<Vec<_>>();
        assert_eq!(untouched_files, vec![live_file]);
        assert!(!raft_log_file_name(tmp_path, untouched_peer_id, 1, 10).exists());
        assert!(raft_log_file_name(tmp_path, untouched_peer_id, 11, 11).exists());
    }
}
