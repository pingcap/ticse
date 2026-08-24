// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::{BTreeSet, HashMap, HashSet, VecDeque},
    fmt::{Display, Formatter},
    io,
    sync::Arc,
    time::Duration,
};

use api_version::ApiV2;
use bytes::{Buf, Bytes};
use kvengine::{
    ShardMeta,
    dfs::{Dfs, FileType},
    encryption_state_from_shard_properties,
};
use kvenginepb::ChangeSet;
use kvproto::raft_serverpb::PeerState;
use pd_client::PdClient;
use protobuf::{Message, ProtobufEnum};
use raft_proto::eraftpb::{self, Entry};
use rfenginepb::{
    FileDependency, RaftEntryRecord, RaftEntrySegment, RaftLogBaseline, RegionExportState,
};
use tikv_util::{
    box_err,
    callback::Callback,
    error, info,
    worker::{Runnable, RunnableWithTimer, Scheduler},
};

use crate::{
    Result,
    store::{
        PeerTag, RegionIdVer, TERM_KEY,
        peer_storage::{
            decode_snap_data, encode_snap_data, load_engine_meta, load_last_peer_state,
        },
        rlog, util,
    },
};

const RAFT_ENTRY_SEGMENT_VERSION: u32 = 1;
/// Object prefix for immutable committed Raft log segments.
pub const RAFT_ENTRY_SEGMENT_OBJECT_PREFIX: &str = "raft_log/segments/";
const RETRY_INTERVAL: Duration = Duration::from_millis(100);

#[derive(Clone, Copy, Debug)]
pub(crate) struct ExportAdvance {
    pub(crate) region_id: u64,
    pub(crate) peer_id: u64,
    pub(crate) durable_commit_index: u64,
}

impl Display for ExportAdvance {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "export region {} peer {} to {}",
            self.region_id, self.peer_id, self.durable_commit_index
        )
    }
}

pub(crate) enum RaftLogExportTask {
    Advance(ExportAdvance),
    Flush(Callback<Result<()>>),
    PublishFinished(PublishOutcome),
}

impl Display for RaftLogExportTask {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Advance(advance) => Display::fmt(advance, f),
            Self::Flush(_) => f.write_str("flush raft log export"),
            Self::PublishFinished(_) => f.write_str("finish raft log export publish"),
        }
    }
}

/// Returns the object prefix for one cluster's committed-log stream.
pub fn segment_object_prefix(cluster_id: u64) -> String {
    format!("{RAFT_ENTRY_SEGMENT_OBJECT_PREFIX}{cluster_id:016x}/")
}

/// Returns the immutable object key for a cluster's `segment_id`.
pub fn segment_key(prefix: &str, cluster_id: u64, segment_id: u64) -> String {
    let segment_path = format!(
        "{}{segment_id:016x}.{}",
        segment_object_prefix(cluster_id),
        FileType::RaftLogSegment.suffix()
    );
    let prefix = prefix.trim_end_matches('/');
    if prefix.is_empty() {
        segment_path
    } else {
        format!("{prefix}/{segment_path}")
    }
}

fn encode_segment(segment: &mut RaftEntrySegment) -> Result<Bytes> {
    segment.checksum = 0;
    let mut checksum_writer = crc32c::Crc32cWriter::new(io::sink());
    segment.write_to_writer(&mut checksum_writer)?;
    segment.checksum = checksum_writer.crc32c();
    Ok(segment.write_to_bytes()?.into())
}

/// Decodes a segment and validates both its checksum and format version.
pub fn decode_segment(data: &[u8]) -> Result<RaftEntrySegment> {
    let mut segment = RaftEntrySegment::new();
    segment.merge_from_bytes(data)?;
    let checksum = segment.checksum;
    segment.checksum = 0;
    let mut checksum_writer = crc32c::Crc32cWriter::new(io::sink());
    segment.write_to_writer(&mut checksum_writer)?;
    if checksum_writer.crc32c() != checksum {
        return Err(box_err!("raft entry segment checksum mismatch"));
    }
    segment.checksum = checksum;
    if segment.version != RAFT_ENTRY_SEGMENT_VERSION {
        return Err(box_err!(
            "unsupported raft entry segment version {}",
            segment.version
        ));
    }
    Ok(segment)
}

fn record_entry(region_id: u64, entry: &Entry) -> RaftEntryRecord {
    let mut record = RaftEntryRecord::new();
    record.region_id = region_id;
    record.index = entry.index;
    record.term = entry.term;
    record.entry_type = entry.get_entry_type() as u32;
    record.proposal_context = entry.context.first().copied().unwrap_or_default() as u32;
    record.data = entry.data.to_vec();
    record
}

/// Reconstructs the original Raft entry represented by an archive record.
pub fn restore_entry(record: &RaftEntryRecord) -> Result<Entry> {
    let entry_type =
        eraftpb::EntryType::from_i32(record.entry_type as i32).ok_or_else(|| -> crate::Error {
            box_err!("invalid raft entry type {}", record.entry_type)
        })?;
    let mut entry = Entry::default();
    entry.index = record.index;
    entry.term = record.term;
    entry.set_entry_type(entry_type);
    if record.proposal_context != 0 {
        if record.proposal_context > u8::MAX as u32 {
            return Err(box_err!(
                "invalid raft proposal context {}",
                record.proposal_context
            ));
        }
        entry.context = vec![record.proposal_context as u8].into();
    }
    entry.data = record.data.clone().into();
    Ok(entry)
}

fn baseline_from_snapshot(
    region_id: u64,
    index: u64,
    term: u64,
    snapshot_data: Bytes,
) -> Result<RaftLogBaseline> {
    let (region, _) = decode_snap_data(&snapshot_data)?;
    if region.id != region_id {
        return Err(box_err!(
            "snapshot region {} does not match {}",
            region.id,
            region_id
        ));
    }
    let mut baseline = RaftLogBaseline::new();
    baseline.region_id = region_id;
    baseline.epoch_version = region.get_region_epoch().version;
    baseline.start_key = region.start_key;
    baseline.end_key = region.end_key;
    baseline.index = index;
    baseline.term = term;
    baseline.snapshot_data = snapshot_data.to_vec();
    Ok(baseline)
}

fn dependency(file_type: FileType, file_id: u64) -> (u32, u64) {
    (file_type as u32, file_id)
}

fn dependencies_from_snapshot(change_set: &ChangeSet) -> BTreeSet<(u32, u64)> {
    let snapshot = change_set.get_snapshot();
    let mut dependencies = BTreeSet::new();
    dependencies.extend(
        snapshot
            .get_l0_creates()
            .iter()
            .map(|file| dependency(FileType::Sst, file.id)),
    );
    dependencies.extend(
        snapshot
            .get_table_creates()
            .iter()
            .map(|file| dependency(FileType::Sst, file.id)),
    );
    dependencies.extend(
        snapshot
            .get_blob_creates()
            .iter()
            .map(|file| dependency(FileType::Blob, file.id)),
    );
    dependencies.extend(
        snapshot
            .get_columnar_creates()
            .iter()
            .map(|file| dependency(FileType::Columnar, file.id)),
    );
    if snapshot.has_schema_meta() && snapshot.get_schema_meta().file_id > 0 {
        dependencies.insert(dependency(
            FileType::Schema,
            snapshot.get_schema_meta().file_id,
        ));
    }
    for index in snapshot.get_vector_indexes() {
        dependencies.extend(
            index
                .get_files()
                .iter()
                .map(|file| dependency(FileType::VectorIndex, file.id)),
        );
    }
    dependencies.extend(
        snapshot
            .get_fts_l0_files()
            .iter()
            .chain(snapshot.get_fts_l1_files())
            .map(|file| dependency(FileType::FtsPackedFile, file.id)),
    );
    dependencies.extend(
        snapshot
            .get_fts_l2_files()
            .iter()
            .map(|file| dependency(FileType::FtsDedicatedFile, file.id)),
    );
    dependencies.extend(
        ShardMeta::new(0, change_set)
            .all_txn_chunk_ids()
            .into_iter()
            .map(|id| dependency(FileType::TxnChunk, id)),
    );
    dependencies
}

fn dependencies_from_change_set(change_set: &ChangeSet) -> BTreeSet<(u32, u64)> {
    let mut dependencies = BTreeSet::new();
    if change_set.has_ingest_files() {
        let ingest = change_set.get_ingest_files();
        dependencies.extend(
            ingest
                .get_l0_creates()
                .iter()
                .map(|file| dependency(FileType::Sst, file.id)),
        );
        dependencies.extend(
            ingest
                .get_table_creates()
                .iter()
                .map(|file| dependency(FileType::Sst, file.id)),
        );
        dependencies.extend(
            ingest
                .get_blob_creates()
                .iter()
                .map(|file| dependency(FileType::Blob, file.id)),
        );
    }
    dependencies
}

fn to_dependencies(dependencies: BTreeSet<(u32, u64)>) -> Vec<FileDependency> {
    dependencies
        .into_iter()
        .map(|(file_type, file_id)| {
            let mut dependency = FileDependency::new();
            dependency.file_type = file_type;
            dependency.file_id = file_id;
            dependency
        })
        .collect()
}

fn baseline_dependencies(snapshot_data: &[u8]) -> Result<Vec<FileDependency>> {
    let (_, change_set) = decode_snap_data(snapshot_data)?;
    Ok(to_dependencies(dependencies_from_snapshot(&change_set)))
}

fn entry_dependencies(
    tag: PeerTag,
    entry: &Entry,
    encryption_state: &mut cloud_encryption::EncryptionState,
    decryption_buf: &mut Vec<u8>,
) -> Result<Vec<FileDependency>> {
    if entry.get_entry_type() != eraftpb::EntryType::EntryNormal || entry.data.is_empty() {
        return Ok(Vec::new());
    }
    let command = util::try_parse_raft_cmd_with_encryption_state(
        tag,
        entry,
        encryption_state,
        decryption_buf,
    )
    .map_err(|err| -> crate::Error { box_err!(err) })?;
    let Some(custom) = rlog::get_custom_log(&command) else {
        return Ok(Vec::new());
    };
    let dependencies = if custom.is_txn_file_ref() {
        custom
            .get_txn_file_ref()?
            .take_chunk_ids()
            .into_iter()
            .map(|id| dependency(FileType::TxnChunk, id))
            .collect()
    } else if rlog::is_engine_meta_log(custom.get_raw()) {
        dependencies_from_change_set(&custom.get_change_set()?)
    } else {
        BTreeSet::new()
    };
    Ok(to_dependencies(dependencies))
}

pub(crate) fn load_export_state(
    raft: &rfengine::RfEngine,
    peer_id: u64,
) -> Result<Option<RegionExportState>> {
    let Some(data) = raft.get_state(peer_id, rfengine::RAFT_LOG_EXPORT_STATE_KEY) else {
        return Ok(None);
    };
    let mut state = RegionExportState::new();
    state.merge_from_bytes(&data)?;
    Ok(Some(state))
}

pub(crate) fn exported_index(
    raft: &rfengine::RfEngine,
    region_id: u64,
    peer_id: u64,
) -> Option<u64> {
    let region_state = load_last_peer_state(raft, peer_id)?;
    let region = region_state.get_region();
    load_export_state(raft, peer_id)
        .ok()
        .flatten()
        .filter(|state| {
            state.region_id == region_id
                && state.peer_id == peer_id
                && state.base_segment_id != 0
                && state.end_segment_id >= state.base_segment_id
                && export_state_matches_region(state, region)
        })
        .map(|state| state.exported_index)
}

pub(crate) type RaftLogExportScheduler = Scheduler<RaftLogExportTask>;

#[derive(Clone)]
struct StagedRegionExportState {
    state: RegionExportState,
    keyspace_id: u32,
    baseline_staged: bool,
    estimated_size: usize,
}

struct StagedSegmentState {
    segment: RaftEntrySegment,
    states: HashMap<u64, StagedRegionExportState>,
    estimated_size: usize,
    flush_required: bool,
}

impl StagedSegmentState {
    fn new(cluster_id: u64) -> Self {
        let mut segment = RaftEntrySegment::new();
        segment.version = RAFT_ENTRY_SEGMENT_VERSION;
        segment.cluster_id = cluster_id;
        Self {
            segment,
            states: HashMap::new(),
            estimated_size: 0,
            flush_required: false,
        }
    }

    fn is_empty(&self) -> bool {
        self.segment.baselines.is_empty() && self.segment.entries.is_empty()
    }

    fn is_full(&self, target_size: usize) -> bool {
        self.estimated_size >= target_size
    }

    fn remaining_size(&self, target_size: usize) -> usize {
        target_size.saturating_sub(self.estimated_size)
    }

    fn stage_baseline(
        &mut self,
        baseline: RaftLogBaseline,
        state: RegionExportState,
        keyspace_id: u32,
    ) {
        let estimated_size = baseline.compute_size() as usize;
        self.estimated_size += estimated_size;
        self.segment.baselines.push(baseline);
        self.states.insert(
            state.region_id,
            StagedRegionExportState {
                state,
                keyspace_id,
                baseline_staged: true,
                estimated_size,
            },
        );
    }

    fn stage_entries(
        &mut self,
        records: Vec<RaftEntryRecord>,
        state: RegionExportState,
        keyspace_id: u32,
    ) {
        let estimated_size = records
            .iter()
            .map(|record| record.compute_size() as usize)
            .sum::<usize>();
        self.estimated_size += estimated_size;
        for record in records {
            self.segment.entries.push(record);
        }
        self.states
            .entry(state.region_id)
            .and_modify(|staged| {
                staged.state = state.clone();
                staged.estimated_size += estimated_size;
            })
            .or_insert(StagedRegionExportState {
                state,
                keyspace_id,
                baseline_staged: false,
                estimated_size,
            });
    }

    fn discard_regions(&mut self, should_discard: impl Fn(u64) -> bool) {
        let mut discarded_size = 0;
        self.states.retain(|&region_id, staged| {
            if should_discard(region_id) {
                discarded_size += staged.estimated_size;
                false
            } else {
                true
            }
        });
        if discarded_size == 0 {
            return;
        }
        self.segment.baselines = std::mem::take(&mut self.segment.baselines)
            .into_vec()
            .into_iter()
            .filter(|baseline| !should_discard(baseline.region_id))
            .collect::<Vec<_>>()
            .into();
        self.segment.entries = std::mem::take(&mut self.segment.entries)
            .into_vec()
            .into_iter()
            .filter(|entry| !should_discard(entry.region_id))
            .collect::<Vec<_>>()
            .into();
        self.estimated_size -= discarded_size;
        // A previous PUT may have succeeded even if its response or the following WAL
        // write failed. Never reuse that immutable object key for changed contents.
        self.segment.segment_id = 0;
        if self.is_empty() {
            self.flush_required = false;
        }
    }

    fn write_states(
        &self,
        wb: &mut rfengine::WriteBatch,
        segment_id: u64,
    ) -> Result<Vec<(u64, u64, u64)>> {
        let mut completed = Vec::with_capacity(self.states.len());
        for staged in self.states.values() {
            let mut state = staged.state.clone();
            if staged.baseline_staged {
                state.base_segment_id = segment_id;
            }
            state.end_segment_id = segment_id;
            write_export_state(wb, &state, staged.keyspace_id)?;
            completed.push((state.region_id, state.peer_id, state.exported_index));
        }
        Ok(completed)
    }
}

fn export_state_matches_region(
    state: &RegionExportState,
    region: &kvproto::metapb::Region,
) -> bool {
    state.region_id == region.id
        && state.epoch_version == region.get_region_epoch().version
        && state.start_key == region.start_key
        && state.end_key == region.end_key
}

fn write_export_state(
    wb: &mut rfengine::WriteBatch,
    state: &RegionExportState,
    keyspace_id: u32,
) -> Result<()> {
    wb.set_state(
        state.peer_id,
        state.region_id,
        keyspace_id,
        rfengine::RAFT_LOG_EXPORT_STATE_KEY,
        &state.write_to_bytes()?,
    );
    Ok(())
}

#[derive(Clone)]
struct RaftLogExportResources {
    raft: rfengine::RfEngine,
    dfs: Arc<dyn Dfs>,
    pd: Arc<dyn PdClient>,
    cluster_id: u64,
    encryption_key_manager: Arc<cloud_encryption::EncryptionKeyManager>,
    master_key: cloud_encryption::MasterKey,
}

pub(crate) enum PublishOutcome {
    Published {
        completed: Vec<(u64, u64, u64)>,
    },
    Failed {
        staged_segment: StagedSegmentState,
        error: crate::Error,
    },
    Deferred(StagedSegmentState),
    Discarded,
}

pub(crate) struct RaftLogExportRunner {
    resources: RaftLogExportResources,
    scheduler: RaftLogExportScheduler,
    segment_target_size: usize,
    pending: HashMap<u64, ExportAdvance>,
    staged_segment: StagedSegmentState,
    publish_in_flight: bool,
    waiting_for_retry: bool,
    flush: Option<Callback<Result<()>>>,
    deferred: VecDeque<RaftLogExportTask>,
}

impl RaftLogExportRunner {
    pub(crate) fn new(
        raft: rfengine::RfEngine,
        kv: kvengine::Engine,
        dfs: Arc<dyn Dfs>,
        pd: Arc<dyn PdClient>,
        cluster_id: u64,
        segment_target_size: usize,
        scheduler: RaftLogExportScheduler,
    ) -> Self {
        assert!(segment_target_size > 0);
        let encryption_key_manager = kv.get_encryption_key_manager();
        let master_key = kv.get_master_key();
        Self {
            resources: RaftLogExportResources {
                raft,
                dfs,
                pd,
                cluster_id,
                encryption_key_manager,
                master_key,
            },
            scheduler,
            segment_target_size,
            pending: HashMap::new(),
            staged_segment: StagedSegmentState::new(cluster_id),
            publish_in_flight: false,
            waiting_for_retry: false,
            flush: None,
            deferred: VecDeque::new(),
        }
    }

    fn record_advance(&mut self, advance: ExportAdvance) {
        self.pending
            .entry(advance.region_id)
            .and_modify(|pending| {
                if pending.peer_id != advance.peer_id
                    || pending.durable_commit_index < advance.durable_commit_index
                {
                    *pending = advance;
                }
            })
            .or_insert(advance);
    }

    fn next_advance(&self) -> Option<ExportAdvance> {
        self.pending.values().copied().find(|advance| {
            !self
                .staged_segment
                .states
                .get(&advance.region_id)
                .is_some_and(|staged| {
                    staged.state.peer_id == advance.peer_id
                        && staged.state.exported_index >= advance.durable_commit_index
                })
        })
    }

    fn prepare_export(&mut self, advance: ExportAdvance) {
        let resources = self.resources.clone();
        let staged = self.staged_segment.states.get(&advance.region_id).cloned();
        let max_size = self.staged_segment.remaining_size(self.segment_target_size);
        let had_staged = staged.is_some();
        let result = (|| {
            let Some(region_state) = load_last_peer_state(&resources.raft, advance.peer_id) else {
                if had_staged {
                    self.staged_segment
                        .discard_regions(|region_id| region_id == advance.region_id);
                }
                self.pending.remove(&advance.region_id);
                return Ok(());
            };
            if region_state.state == PeerState::Tombstone
                || region_state.get_region().id != advance.region_id
            {
                if had_staged {
                    self.staged_segment
                        .discard_regions(|region_id| region_id == advance.region_id);
                }
                self.pending.remove(&advance.region_id);
                return Ok(());
            }
            let region = region_state.get_region();
            if region.get_peers().len() != 1 {
                return Err(box_err!(
                    "committed Raft log export requires one replica, region {} has {}",
                    region.id,
                    region.get_peers().len()
                ));
            }
            let keyspace_id =
                ApiV2::get_u32_keyspace_id_by_key(region.get_start_key()).unwrap_or_default();
            let staged = staged.filter(|staged| {
                staged.state.peer_id == advance.peer_id
                    && export_state_matches_region(&staged.state, region)
            });
            if had_staged && staged.is_none() {
                self.staged_segment
                    .discard_regions(|region_id| region_id == advance.region_id);
            }
            let mut state = if let Some(staged) = &staged {
                staged.state.clone()
            } else {
                let mut state =
                    load_export_state(&resources.raft, advance.peer_id)?.unwrap_or_default();
                if state.base_segment_id != 0 && !export_state_matches_region(&state, region) {
                    // Invalidate an old epoch before waiting for its replacement. Backup readers
                    // must never observe a stale range while the new epoch is waiting for its
                    // initial-flush baseline.
                    state = invalid_state(region.id, advance.peer_id);
                    persist_state(&resources.raft, &state, keyspace_id)?;
                }
                state
            };
            if state.base_segment_id != 0 && state.exported_index >= advance.durable_commit_index {
                self.pending.remove(&advance.region_id);
                return Ok(());
            }

            let Some(shard_meta) = load_export_shard_meta(&resources.raft, advance, region) else {
                self.pending.remove(&advance.region_id);
                return Ok(());
            };

            let mut baseline = None;
            let mut remaining_size = max_size;
            if state.base_segment_id == 0 && staged.is_none() {
                let mut term = shard_meta
                    .get_property(TERM_KEY)
                    .ok_or_else(|| -> crate::Error { box_err!("missing snapshot term") })?;
                let snapshot_data = encode_snap_data(region, &shard_meta.to_change_set());
                let new_baseline = baseline_from_snapshot(
                    region.id,
                    shard_meta.data_sequence,
                    term.get_u64_le(),
                    snapshot_data,
                )?;
                let dependencies = baseline_dependencies(&new_baseline.snapshot_data)?
                    .iter()
                    .map(|dependency| (dependency.file_type, dependency.file_id))
                    .collect::<BTreeSet<_>>();

                state.region_id = region.id;
                state.peer_id = advance.peer_id;
                state.exported_index = shard_meta.data_sequence;
                state.epoch_version = region.get_region_epoch().version;
                state.start_key = region.start_key.clone();
                state.end_key = region.end_key.clone();
                state.dependency_objects = to_dependencies(dependencies).into();
                remaining_size =
                    remaining_size.saturating_sub(new_baseline.compute_size() as usize);
                baseline = Some(new_baseline);
            }

            let mut records = Vec::new();
            if state.exported_index < advance.durable_commit_index && remaining_size > 0 {
                let mut entries = Vec::new();
                resources.raft.fetch_raft_entries_to(
                    advance.peer_id,
                    state.exported_index + 1,
                    advance.durable_commit_index + 1,
                    Some(remaining_size),
                    &mut entries,
                    None,
                )?;
                if entries.is_empty() || entries[0].index != state.exported_index + 1 {
                    if baseline.is_none() {
                        self.pending.remove(&advance.region_id);
                        return Ok(());
                    }
                } else {
                    let tag = PeerTag::new(
                        resources.raft.get_engine_id(),
                        RegionIdVer::new(region.id, region.get_region_epoch().version),
                    );
                    let mut encryption_state = encryption_state_from_shard_properties(
                        &shard_meta.get_properties_pb(),
                        resources.encryption_key_manager.clone(),
                        &resources.master_key,
                        Some(shard_meta.range.keyspace_id),
                    );
                    let mut dependencies = state
                        .dependency_objects
                        .iter()
                        .map(|dependency| (dependency.file_type, dependency.file_id))
                        .collect::<BTreeSet<_>>();
                    let mut decryption_buf = Vec::new();
                    records.reserve(entries.len());
                    for entry in &entries {
                        for dependency in entry_dependencies(
                            tag,
                            entry,
                            &mut encryption_state,
                            &mut decryption_buf,
                        )? {
                            dependencies.insert((dependency.file_type, dependency.file_id));
                        }
                        records.push(record_entry(state.region_id, entry));
                    }
                    state.exported_index = entries.last().unwrap().index;
                    state.dependency_objects = to_dependencies(dependencies).into();
                }
            }

            let records_empty = records.is_empty();
            let exported_index = state.exported_index;
            if let Some(baseline) = baseline {
                self.staged_segment
                    .stage_baseline(baseline, state.clone(), keyspace_id);
            }
            if !records_empty {
                self.staged_segment
                    .stage_entries(records, state, keyspace_id);
            }
            if records_empty
                && exported_index < advance.durable_commit_index
                && !self.staged_segment.is_full(self.segment_target_size)
            {
                self.pending.remove(&advance.region_id);
            }
            Ok(())
        })();

        if let Err(err) = result {
            error!("raft log export prepare failed";
                "region_id" => advance.region_id,
                "peer_id" => advance.peer_id,
                "target_index" => advance.durable_commit_index,
                "err" => ?err);
            self.pending.remove(&advance.region_id);
        }
    }

    fn start_publish(&mut self, force: bool) -> bool {
        if self.staged_segment.is_empty()
            || (!force && !self.staged_segment.is_full(self.segment_target_size))
        {
            return false;
        }

        self.staged_segment.flush_required = true;
        let staged_segment = std::mem::replace(
            &mut self.staged_segment,
            StagedSegmentState::new(self.resources.cluster_id),
        );
        let resources = self.resources.clone();
        let segment_target_size = self.segment_target_size;
        let scheduler = self.scheduler.clone();
        let runtime = resources.dfs.get_runtime().handle().clone();
        self.publish_in_flight = true;
        let job = runtime.spawn(async move {
            let result =
                publish_staged_segment(resources, staged_segment, segment_target_size, force).await;
            if let Err(err) = scheduler.schedule_force(RaftLogExportTask::PublishFinished(result)) {
                error!("failed to finish raft log export publish job"; "err" => ?err);
            }
        });
        drop(job);
        true
    }

    fn handle_publish_result(&mut self, outcome: PublishOutcome) {
        self.publish_in_flight = false;
        match outcome {
            PublishOutcome::Published { completed } => {
                for (region_id, peer_id, exported_index) in completed {
                    if self.pending.get(&region_id).is_some_and(|advance| {
                        advance.peer_id == peer_id && advance.durable_commit_index <= exported_index
                    }) {
                        self.pending.remove(&region_id);
                    }
                }
            }
            PublishOutcome::Failed {
                staged_segment,
                error,
            } => {
                let error_message = error.to_string();
                self.staged_segment = staged_segment;
                self.waiting_for_retry = true;
                error!("raft log export publish job failed"; "err" => %error_message);
                if self.flush.is_some() {
                    self.finish_flush(Err(error));
                }
            }
            PublishOutcome::Deferred(mut staged_segment) => {
                staged_segment.flush_required = false;
                self.staged_segment = staged_segment;
            }
            PublishOutcome::Discarded => {}
        }
    }

    fn finish_flush(&mut self, result: Result<()>) {
        let callback = self.flush.take().unwrap();
        callback(result);
        self.promote_deferred();
    }

    fn promote_deferred(&mut self) {
        while self.flush.is_none() {
            let Some(task) = self.deferred.pop_front() else {
                break;
            };
            match task {
                RaftLogExportTask::Advance(advance) => self.record_advance(advance),
                RaftLogExportTask::Flush(callback) => {
                    self.flush = Some(callback);
                }
                RaftLogExportTask::PublishFinished(_) => unreachable!(),
            }
        }
    }

    fn kick(&mut self) {
        loop {
            if self.publish_in_flight || self.waiting_for_retry {
                return;
            }
            if self.staged_segment.flush_required {
                if self.start_publish(true) {
                    return;
                }
                continue;
            }
            if self.staged_segment.is_full(self.segment_target_size) {
                if self.start_publish(false) {
                    return;
                }
                continue;
            }
            if let Some(advance) = self.next_advance() {
                self.prepare_export(advance);
                continue;
            }
            if self.flush.is_some() {
                if !self.staged_segment.is_empty() {
                    if self.start_publish(true) {
                        return;
                    }
                    continue;
                }
                self.finish_flush(Ok(()));
                continue;
            }
            return;
        }
    }
}

impl Runnable for RaftLogExportRunner {
    type Task = RaftLogExportTask;

    fn run(&mut self, task: RaftLogExportTask) {
        match task {
            RaftLogExportTask::PublishFinished(result) => self.handle_publish_result(result),
            task if self.flush.is_some() => self.deferred.push_back(task),
            RaftLogExportTask::Advance(advance) => self.record_advance(advance),
            RaftLogExportTask::Flush(callback) => {
                self.flush = Some(callback);
            }
        }
        self.kick();
    }

    fn shutdown(&mut self) {
        if let Some(flush) = self.flush.take() {
            flush(Err(box_err!("raft log export worker stopped")));
        }
        for task in self.deferred.drain(..) {
            if let RaftLogExportTask::Flush(callback) = task {
                callback(Err(box_err!("raft log export worker stopped")));
            }
        }
        info!("raft log export worker stopped"; "pending_regions" => self.pending.len());
    }
}

impl RunnableWithTimer for RaftLogExportRunner {
    fn on_timeout(&mut self) {
        self.waiting_for_retry = false;
        self.kick();
    }

    fn get_interval(&self) -> Duration {
        RETRY_INTERVAL
    }
}

fn invalid_state(region_id: u64, peer_id: u64) -> RegionExportState {
    let mut state = RegionExportState::new();
    state.region_id = region_id;
    state.peer_id = peer_id;
    state
}

fn persist_state(
    raft: &rfengine::RfEngine,
    state: &RegionExportState,
    keyspace_id: u32,
) -> Result<()> {
    let mut wb = rfengine::WriteBatch::new();
    write_export_state(&mut wb, state, keyspace_id)?;
    raft.write(wb)?;
    Ok(())
}

fn load_export_shard_meta(
    raft: &rfengine::RfEngine,
    advance: ExportAdvance,
    region: &kvproto::metapb::Region,
) -> Option<ShardMeta> {
    let shard_meta = load_engine_meta(raft, raft.get_engine_id(), advance.peer_id)?;
    let raw_start_key = util::raw_start_key(region);
    let raw_end_key = util::raw_end_key(region);
    if !shard_meta.initial_flushed()
        || shard_meta.id != region.id
        || shard_meta.ver != region.get_region_epoch().version
        || shard_meta.range.outer_start.as_ref() != raw_start_key.as_slice()
        || shard_meta.range.outer_end.as_ref() != raw_end_key.as_slice()
    {
        return None;
    }

    // RfEngine exposes a write batch in memory before its I/O worker persists it.
    // Wait for the Advance that makes every referenced file durable.
    if shard_meta.seq > advance.durable_commit_index
        || shard_meta.data_sequence > advance.durable_commit_index
    {
        return None;
    }
    Some(shard_meta)
}

fn discard_stale_staged_regions(
    raft: &rfengine::RfEngine,
    staged_segment: &mut StagedSegmentState,
) {
    let stale_regions = staged_segment
        .states
        .iter()
        .filter_map(|(&region_id, staged)| {
            let Some(region_state) = load_last_peer_state(raft, staged.state.peer_id) else {
                return Some(region_id);
            };
            let region = region_state.get_region();
            (region_state.state != PeerState::Normal
                || region.id != region_id
                || !export_state_matches_region(&staged.state, region))
            .then_some(region_id)
        })
        .collect::<HashSet<_>>();
    staged_segment.discard_regions(|region_id| stale_regions.contains(&region_id));
}

async fn publish_staged_segment(
    resources: RaftLogExportResources,
    mut staged_segment: StagedSegmentState,
    segment_target_size: usize,
    force: bool,
) -> PublishOutcome {
    discard_stale_staged_regions(&resources.raft, &mut staged_segment);
    if staged_segment.is_empty() {
        return PublishOutcome::Discarded;
    }
    if !force && !staged_segment.is_full(segment_target_size) {
        return PublishOutcome::Deferred(staged_segment);
    }

    let result = async {
        if staged_segment.segment.segment_id == 0 {
            staged_segment.segment.segment_id = resources.pd.get_tso().await?.into_inner();
        }
        let segment_id = staged_segment.segment.segment_id;
        let key = segment_key(
            &resources.dfs.get_prefix(),
            resources.cluster_id,
            segment_id,
        );
        let data = encode_segment(&mut staged_segment.segment)?;
        resources
            .dfs
            .put_object(key.clone(), data, key)
            .await
            .map_err(|err| -> crate::Error { box_err!(err) })?;

        let mut wb = rfengine::WriteBatch::new();
        let completed = staged_segment.write_states(&mut wb, segment_id)?;
        resources.raft.write(wb)?;
        Ok(completed)
    }
    .await;

    let outcome = match result {
        Ok(completed) => PublishOutcome::Published { completed },
        Err(error) => PublishOutcome::Failed {
            staged_segment,
            error,
        },
    };
    outcome
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use kvengine::dfs::InMemFs;
    use kvproto::metapb::{Region, RegionEpoch};
    use test_pd_client::TestPdClient;

    use super::*;
    use crate::store::{
        RAFT_INIT_LOG_INDEX, peer_storage::encode_snap_data, tests::new_test_engines,
    };

    #[test]
    fn test_segment_round_trip_and_checksum() {
        let mut region = Region::default();
        region.id = 7;
        region.region_epoch = protobuf::SingularPtrField::some(RegionEpoch {
            version: 9,
            ..Default::default()
        });
        region.start_key = b"a".to_vec();
        region.end_key = b"z".to_vec();
        let snapshot_data = encode_snap_data(&region, &ChangeSet::default());

        let mut entry = Entry::default();
        entry.index = 12;
        entry.term = 3;
        entry.context = vec![5].into();
        entry.data = b"data".to_vec().into();

        let mut segment = RaftEntrySegment::new();
        segment.version = RAFT_ENTRY_SEGMENT_VERSION;
        segment.segment_id = 42;
        segment.cluster_id = 7;
        segment
            .baselines
            .push(baseline_from_snapshot(7, 10, 2, snapshot_data).unwrap());
        segment.entries.push(record_entry(7, &entry));
        let encoded = encode_segment(&mut segment).unwrap();
        let decoded = decode_segment(&encoded).unwrap();
        assert_eq!(decoded.segment_id, 42);
        assert_eq!(decoded.cluster_id, 7);
        assert_eq!(restore_entry(&decoded.entries[0]).unwrap(), entry);

        let mut corrupted = encoded.to_vec();
        *corrupted.last_mut().unwrap() ^= 1;
        decode_segment(&corrupted).unwrap_err();
    }

    #[test]
    fn test_segment_key() {
        assert_eq!(
            segment_key("", 7, 42),
            "raft_log/segments/0000000000000007/000000000000002a.segment"
        );
        assert_eq!(
            segment_key("backup/root/", 7, 42),
            "backup/root/raft_log/segments/0000000000000007/000000000000002a.segment"
        );
    }

    #[test]
    fn test_staged_segment_state_merges_regions_and_write_batch() {
        let mut staged_segment = StagedSegmentState::new(7);

        let mut baseline = RaftLogBaseline::new();
        baseline.region_id = 1;
        baseline.index = 10;
        let mut first_state = RegionExportState::new();
        first_state.region_id = 1;
        first_state.peer_id = 11;
        first_state.exported_index = 10;
        staged_segment.stage_baseline(baseline, first_state.clone(), 3);

        let mut first_entry = Entry::default();
        first_entry.index = 11;
        first_state.exported_index = first_entry.index;
        staged_segment.stage_entries(
            vec![record_entry(first_state.region_id, &first_entry)],
            first_state,
            3,
        );

        let mut second_state = RegionExportState::new();
        second_state.region_id = 2;
        second_state.peer_id = 22;
        second_state.base_segment_id = 8;
        let mut second_entry = Entry::default();
        second_entry.index = 20;
        second_state.exported_index = second_entry.index;
        staged_segment.stage_entries(
            vec![record_entry(second_state.region_id, &second_entry)],
            second_state,
            4,
        );

        assert_eq!(staged_segment.segment.baselines.len(), 1);
        assert_eq!(staged_segment.segment.entries.len(), 2);
        assert_eq!(staged_segment.states.len(), 2);

        let mut wb = rfengine::WriteBatch::new();
        let mut completed = staged_segment.write_states(&mut wb, 42).unwrap();
        completed.sort_unstable();
        assert_eq!(completed, vec![(1, 11, 11), (2, 22, 20)]);

        let first = wb
            .get_state(11, rfengine::RAFT_LOG_EXPORT_STATE_KEY)
            .unwrap();
        let first = protobuf::parse_from_bytes::<RegionExportState>(first).unwrap();
        assert_eq!(first.base_segment_id, 42);
        assert_eq!(first.end_segment_id, 42);
        assert_eq!(first.exported_index, 11);

        let second = wb
            .get_state(22, rfengine::RAFT_LOG_EXPORT_STATE_KEY)
            .unwrap();
        let second = protobuf::parse_from_bytes::<RegionExportState>(second).unwrap();
        assert_eq!(second.base_segment_id, 8);
        assert_eq!(second.end_segment_id, 42);
        assert_eq!(second.exported_index, 20);

        staged_segment.discard_regions(|region_id| region_id == 1);
        assert_eq!(staged_segment.segment.baselines.len(), 0);
        assert_eq!(staged_segment.segment.entries.len(), 1);
        assert_eq!(staged_segment.segment.entries[0].region_id, 2);
        assert!(!staged_segment.states.contains_key(&1));
    }

    #[test]
    fn test_advance_stages_until_explicit_flush() {
        let (engines, _dir) = new_test_engines();
        let pd = Arc::new(TestPdClient::new(1, false));
        let dfs = Arc::new(InMemFs::new());
        let mut worker = tikv_util::worker::LazyWorker::new("test-raft-log-export-worker");
        let scheduler = worker.scheduler();
        let runner = RaftLogExportRunner::new(
            engines.raft.clone(),
            engines.kv.clone(),
            dfs.clone(),
            pd,
            1,
            256 * 1024 * 1024,
            scheduler.clone(),
        );
        assert!(worker.start_with_timer(runner));
        let advance = ExportAdvance {
            region_id: 1,
            peer_id: 1,
            durable_commit_index: RAFT_INIT_LOG_INDEX,
        };

        scheduler
            .schedule_force(RaftLogExportTask::Advance(advance))
            .unwrap();
        let (result_tx, result_rx) = std::sync::mpsc::channel();
        scheduler
            .schedule_force(RaftLogExportTask::Flush(Box::new(move |result| {
                result_tx.send(result).unwrap();
            })))
            .unwrap();
        result_rx
            .recv_timeout(Duration::from_secs(5))
            .unwrap()
            .unwrap();

        let state = load_export_state(&engines.raft, advance.peer_id)
            .unwrap()
            .unwrap();
        assert_eq!(state.exported_index, RAFT_INIT_LOG_INDEX);
        assert_ne!(state.base_segment_id, 0);
        assert_eq!(state.end_segment_id, state.base_segment_id);
        let key = segment_key(&dfs.get_prefix(), 1, state.base_segment_id);
        let data = dfs.object(&key).unwrap();
        let segment = decode_segment(&data).unwrap();
        assert_eq!(segment.baselines.len(), 1);
        assert_eq!(segment.baselines[0].region_id, advance.region_id);
        worker.stop();
    }

    #[test]
    fn test_failed_flush_retries_staged_segment() {
        let (engines, _dir) = new_test_engines();
        let pd = Arc::new(TestPdClient::new(1, false));
        let dfs = Arc::new(InMemFs::new());
        let mut worker = tikv_util::worker::LazyWorker::new("test-raft-log-export-worker");
        let scheduler = worker.scheduler();
        let runner = RaftLogExportRunner::new(
            engines.raft.clone(),
            engines.kv.clone(),
            dfs.clone(),
            pd.clone(),
            1,
            256 * 1024 * 1024,
            scheduler.clone(),
        );
        assert!(worker.start_with_timer(runner));
        let advance = ExportAdvance {
            region_id: 1,
            peer_id: 1,
            durable_commit_index: RAFT_INIT_LOG_INDEX,
        };
        scheduler
            .schedule_force(RaftLogExportTask::Advance(advance))
            .unwrap();
        pd.trigger_tso_failure();
        let (first_tx, first_rx) = std::sync::mpsc::channel();
        scheduler
            .schedule_force(RaftLogExportTask::Flush(Box::new(move |result| {
                first_tx.send(result).unwrap();
            })))
            .unwrap();
        first_rx
            .recv_timeout(Duration::from_secs(5))
            .unwrap()
            .unwrap_err();
        assert!(
            load_export_state(&engines.raft, advance.peer_id)
                .unwrap()
                .is_none()
        );

        let (retry_tx, retry_rx) = std::sync::mpsc::channel();
        scheduler
            .schedule_force(RaftLogExportTask::Flush(Box::new(move |result| {
                retry_tx.send(result).unwrap();
            })))
            .unwrap();
        retry_rx
            .recv_timeout(Duration::from_secs(5))
            .unwrap()
            .unwrap();
        let state = load_export_state(&engines.raft, advance.peer_id)
            .unwrap()
            .unwrap();
        assert_ne!(state.base_segment_id, 0);
        let key = segment_key(&dfs.get_prefix(), 1, state.base_segment_id);
        assert!(dfs.object(&key).is_some());
        worker.stop();
    }
}
