// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    convert::TryFrom,
    fmt::{Display, Formatter},
    io,
    sync::Arc,
    time::Duration,
};

use api_version::ApiV2;
use bytes::Bytes;
use kvengine::{
    ShardMeta,
    dfs::{Dfs, FileType},
    encryption_state_from_shard_properties,
};
use pd_client::PdClient;
use protobuf::{Message, ProtobufEnum};
use raft_proto::eraftpb::{self, Entry};
use rfenginepb::{
    FileDependency, RaftEntryRecord, RaftEntrySegment, RaftEntrySegmentData,
    RaftEntrySegmentDataFile, RaftLogBaseline, RegionExportState,
};
use slog_global::warn;
use tikv_util::{
    box_err,
    callback::Callback,
    codec::bytes::{encode_bytes, encode_bytes_maybe_empty},
    error, info,
    worker::{Runnable, RunnableWithTimer, Scheduler},
};

use crate::{
    RaftRouter, RaftStoreRouter, Result,
    store::{
        CasualMessage, PeerTag, ProposalContext, RegionIdVer,
        metrics::{
            NATIVE_BR_RAFT_LOG_EXPORT_BASELINE_COUNTER,
            NATIVE_BR_RAFT_LOG_EXPORT_RFENGINE_WRITE_DURATION_SECONDS,
            NATIVE_BR_RAFT_LOG_EXPORT_SEGMENT_PHYSICAL_BYTES,
        },
        peer_storage::{
            RAFT_LOG_EXPORT_STATE_KEY, decode_snap_data, encode_snap_data, load_engine_meta,
        },
        rlog, util,
    },
};

const RAFT_ENTRY_SEGMENT_VERSION: u32 = 1;
pub(crate) const RAFT_LOG_EXPORT_STATE_PREFIX: &[u8] = b"RLES\x01";
/// Object prefix for immutable committed Raft log segments.
pub const RAFT_ENTRY_SEGMENT_OBJECT_PREFIX: &str = "raft_log/segments/";
/// Object prefix for committed Raft log segment data files.
pub const RAFT_ENTRY_SEGMENT_DATA_OBJECT_PREFIX: &str = "raft_log/segment_data/";
const RETRY_INTERVAL: Duration = Duration::from_millis(100);

#[derive(Clone, Copy, Debug)]
pub(crate) struct ExportAdvance {
    pub(crate) region_id: u64,
    pub(crate) peer_id: u64,
    pub(crate) commit_index: u64,
}

impl Display for ExportAdvance {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "export region {} peer {} to {}",
            self.region_id, self.peer_id, self.commit_index
        )
    }
}

pub(crate) enum RaftLogExportTask {
    Advance(ExportAdvance),
    ExportCommittedLogs(Vec<ExportAdvance>, Callback<Result<()>>),
    PublishFinished(PublishOutcome),
}

impl Display for RaftLogExportTask {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Advance(advance) => Display::fmt(advance, f),
            Self::ExportCommittedLogs(advances, _) => {
                write!(f, "export committed logs for {} regions", advances.len())
            }
            Self::PublishFinished(_) => f.write_str("finish raft log export publish"),
        }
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

fn encode_segment_data_file(
    segment: &mut RaftEntrySegment,
    compression_type: rfengine::CompressionType,
) -> Result<Bytes> {
    let data = encode_segment(segment)?;
    match compression_type {
        rfengine::CompressionType::NoCompression => Ok(data),
        rfengine::CompressionType::Lz4Compression => {
            let mut compressed = Vec::new();
            rfengine::compress_lz4(&data, &mut compressed)
                .map_err(|err| -> crate::Error { box_err!(err) })?;
            Ok(compressed.into())
        }
    }
}

/// Decompresses, decodes, and validates a committed Raft log data file.
pub fn decode_segment_data_file(data: &[u8], compression_type: u32) -> Result<RaftEntrySegment> {
    if compression_type == rfengine::CompressionType::NoCompression.to() {
        return decode_segment(data);
    }
    if compression_type != rfengine::CompressionType::Lz4Compression.to() {
        return Err(box_err!(
            "unsupported raft entry segment compression type {}",
            compression_type
        ));
    }
    let decompressed =
        rfengine::decompress_lz4(data).map_err(|err| -> crate::Error { box_err!(err) })?;
    decode_segment(&decompressed)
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

fn append_repeated<T>(target: &mut protobuf::RepeatedField<T>, mut values: Vec<T>) {
    if target.is_empty() {
        *target = values.into();
        return;
    }
    let mut existing = std::mem::take(target).into_vec();
    existing.append(&mut values);
    *target = existing.into();
}

/// Reconstructs the original Raft entry from a `RaftEntryRecord`.
pub fn restore_entry(record: &RaftEntryRecord) -> Entry {
    let entry_type = eraftpb::EntryType::from_i32(record.entry_type as i32).unwrap();
    let mut entry = Entry::default();
    entry.index = record.index;
    entry.term = record.term;
    entry.set_entry_type(entry_type);
    if record.proposal_context != 0 {
        entry.context = vec![record.proposal_context as u8].into();
    }
    entry.data = record.data.clone().into();
    entry
}

fn baseline_from_snapshot(snapshot_data: Bytes) -> Result<RaftLogBaseline> {
    let (region, change_set) = decode_snap_data(&snapshot_data)?;
    let mut baseline = RaftLogBaseline::new();
    baseline.region_id = region.id;
    baseline.epoch_version = region.get_region_epoch().version;
    baseline.index = change_set.get_snapshot().data_sequence;
    baseline.snapshot_data = snapshot_data.to_vec();
    Ok(baseline)
}

fn dependency(file_type: FileType, file_id: u64) -> (u32, u64) {
    (file_type as u32, file_id)
}

fn dependencies_from_ingest_files(ingest_files: &kvenginepb::IngestFiles) -> BTreeSet<(u32, u64)> {
    let mut dependencies = BTreeSet::new();
    dependencies.extend(
        ingest_files
            .get_l0_creates()
            .iter()
            .map(|file| dependency(FileType::Sst, file.id)),
    );
    dependencies.extend(
        ingest_files
            .get_table_creates()
            .iter()
            .map(|file| dependency(FileType::Sst, file.id)),
    );
    dependencies.extend(
        ingest_files
            .get_blob_creates()
            .iter()
            .map(|file| dependency(FileType::Blob, file.id)),
    );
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

#[derive(Default)]
struct EntryExportMetadata {
    dependencies: Vec<FileDependency>,
    has_flush: bool,
}

// Ingest is encoded as an engine-meta ChangeSet. Replaying its ingest_files
// opens the referenced SST/blob objects, while replaying a txn-file command
// opens its chunks. Flush and compaction also use engine-meta ChangeSets, but
// their files are physical outputs rather than entry dependencies. A flush is
// still reported so baseline rotation only uses a newly created snapshot.
fn entry_export_metadata(
    tag: PeerTag,
    entry: &Entry,
    encryption_state: &mut cloud_encryption::EncryptionState,
    decryption_buf: &mut Vec<u8>,
) -> Result<EntryExportMetadata> {
    if entry.get_entry_type() != eraftpb::EntryType::EntryNormal
        || entry.data.is_empty()
        // Only preprocessed entries can introduce external files. Avoid decrypting and
        // decoding every ordinary OLTP entry on the single export worker.
        || !ProposalContext::from_bytes(&entry.context).contains(ProposalContext::PRE_PROCESS)
    {
        return Ok(EntryExportMetadata::default());
    }
    let command = util::try_parse_raft_cmd_with_encryption_state(
        tag,
        entry,
        encryption_state,
        decryption_buf,
    )
    .map_err(|err| -> crate::Error { box_err!(err) })?;
    let Some(custom) = rlog::get_custom_log(&command) else {
        return Ok(EntryExportMetadata::default());
    };
    let (dependencies, has_flush) = if custom.is_txn_file_ref() {
        let dependencies = custom
            .get_txn_file_ref()?
            .take_chunk_ids()
            .into_iter()
            .map(|id| dependency(FileType::TxnChunk, id))
            .collect();
        (dependencies, false)
    } else if rlog::is_engine_meta_log(custom.get_raw()) {
        let change_set = custom.get_change_set()?;
        let dependencies = if change_set.has_ingest_files() {
            dependencies_from_ingest_files(change_set.get_ingest_files())
        } else {
            BTreeSet::new()
        };
        (dependencies, change_set.has_flush())
    } else {
        (BTreeSet::new(), false)
    };
    Ok(EntryExportMetadata {
        dependencies: to_dependencies(dependencies),
        has_flush,
    })
}

pub(crate) fn load_export_state(
    raft: &rfengine::RfEngine,
    peer_id: u64,
) -> Result<Option<RegionExportState>> {
    let Some(data) = raft.get_state(peer_id, RAFT_LOG_EXPORT_STATE_KEY) else {
        return Ok(None);
    };
    let mut state = RegionExportState::new();
    state.merge_from_bytes(&data)?;
    Ok(Some(state))
}

pub(crate) fn load_valid_export_state(
    raft: &rfengine::RfEngine,
    peer_id: u64,
    region: &kvproto::metapb::Region,
    min_index: u64,
) -> Option<RegionExportState> {
    load_export_state(raft, peer_id)
        .ok()
        .flatten()
        .filter(|state| export_state_is_valid(state, region, min_index))
}

pub(crate) type RaftLogExportScheduler = Scheduler<RaftLogExportTask>;

#[derive(Clone)]
pub(crate) struct RegionExportProgress {
    peer_id: u64,
    state: RegionExportState,
    baseline_staged: bool,
    estimated_size: usize,
}

impl RegionExportProgress {
    fn load(
        raft: &rfengine::RfEngine,
        peer_id: u64,
        region: &kvproto::metapb::Region,
        truncated_index: u64,
    ) -> Result<Self> {
        let loaded = load_export_state(raft, peer_id)?;
        let state = match loaded {
            Some(state) if export_state_is_valid(&state, region, truncated_index) => state,
            _ => invalid_state(region, truncated_index),
        };
        Ok(Self {
            peer_id,
            state,
            baseline_staged: false,
            estimated_size: 0,
        })
    }

    fn matches(
        &self,
        peer_id: u64,
        region: &kvproto::metapb::Region,
        truncated_index: u64,
    ) -> bool {
        self.peer_id == peer_id
            && self.state.exported_index >= truncated_index
            && export_state_matches_region(&self.state, region)
    }

    fn has_baseline(&self) -> bool {
        self.state.base_segment_id != 0 || self.baseline_staged
    }

    fn should_rotate_baseline(&self, max_entry_bytes: Option<u64>) -> bool {
        max_entry_bytes.is_some_and(|max_entry_bytes| {
            self.state.estimated_entry_bytes_since_baseline > max_entry_bytes
        })
    }

    fn stage_baseline(&mut self, region: &kvproto::metapb::Region, exported_index: u64) {
        self.state = invalid_state(region, exported_index);
        self.baseline_staged = true;
    }

    fn stage_rotated_baseline(
        &mut self,
        estimated_entry_bytes: u64,
        dependencies: Vec<FileDependency>,
    ) {
        self.state.dependency_objects = dependencies.into();
        self.state.estimated_entry_bytes_since_baseline = estimated_entry_bytes;
        self.baseline_staged = true;
    }

    fn stage_entries(
        &mut self,
        exported_index: u64,
        dependencies: Vec<FileDependency>,
        estimated_entry_bytes: u64,
    ) {
        self.state.exported_index = exported_index;
        self.state.dependency_objects = dependencies.into();
        self.state.estimated_entry_bytes_since_baseline = self
            .state
            .estimated_entry_bytes_since_baseline
            .saturating_add(estimated_entry_bytes);
    }
}

struct ProgressBuffer {
    cluster_id: u64,
    regions: HashMap<u64, BufferedRegion>,
    estimated_size: usize,
}

struct BufferedRegion {
    progress: RegionExportProgress,
    keyspace_id: u32,
    baselines: Vec<RaftLogBaseline>,
    entries: Vec<RaftEntryRecord>,
}

impl BufferedRegion {
    fn new(progress: RegionExportProgress, keyspace_id: u32) -> Self {
        Self {
            progress,
            keyspace_id,
            baselines: Vec::new(),
            entries: Vec::new(),
        }
    }
}

struct AdvanceResult {
    has_flush: bool,
    previous_exported_index: u64,
    estimated_entry_bytes_after_baseline: u64,
    dependencies_after_baseline: Vec<FileDependency>,
}

struct FetchedEntries {
    records: Vec<RaftEntryRecord>,
    dependencies: Vec<FileDependency>,
    dependencies_after_baseline: Vec<FileDependency>,
    has_flush: bool,
}

impl ProgressBuffer {
    fn new(cluster_id: u64) -> Self {
        Self {
            cluster_id,
            regions: HashMap::new(),
            estimated_size: 0,
        }
    }

    fn is_empty(&self) -> bool {
        self.estimated_size == 0
    }

    fn is_full(&self, target_size: usize) -> bool {
        self.estimated_size >= target_size
    }

    fn load(
        &mut self,
        raft: &rfengine::RfEngine,
        advance: ExportAdvance,
        region: &kvproto::metapb::Region,
        keyspace_id: u32,
        truncated_index: u64,
    ) -> Result<()> {
        if let Some(buffered) = self.regions.get(&advance.region_id) {
            if buffered.keyspace_id == keyspace_id
                && buffered
                    .progress
                    .matches(advance.peer_id, region, truncated_index)
            {
                if buffered.progress.has_baseline() {
                    return Ok(());
                }
            } else {
                let progress = &buffered.progress;
                warn!("discard stale raft log export progress";
                    "region_id" => advance.region_id,
                    "peer_id" => advance.peer_id,
                    "progress_peer_id" => progress.peer_id,
                    "target_index" => advance.commit_index,
                    "exported_index" => progress.state.exported_index,
                    "truncated_index" => truncated_index,
                    "matches_region" => export_state_matches_region(&progress.state, region));
                self.remove_region(advance.region_id);
            }
        }
        let progress = RegionExportProgress::load(raft, advance.peer_id, region, truncated_index)?;
        self.regions.insert(
            advance.region_id,
            BufferedRegion::new(progress, keyspace_id),
        );
        Ok(())
    }

    fn stage_baseline(&mut self, region: &kvproto::metapb::Region, baseline: RaftLogBaseline) {
        let estimated_size = baseline.compute_size() as usize;
        let buffered = self.regions.get_mut(&region.id).unwrap();
        buffered.progress.stage_baseline(region, baseline.index);
        buffered.progress.estimated_size += estimated_size;
        buffered.baselines.push(baseline);
        self.estimated_size += estimated_size;
    }

    fn stage_entries(
        &mut self,
        region_id: u64,
        records: Vec<RaftEntryRecord>,
        exported_index: u64,
        dependencies: Vec<FileDependency>,
        rotation_baseline_index: Option<u64>,
    ) -> u64 {
        let mut estimated_entry_bytes = 0u64;
        let mut estimated_entry_bytes_after_baseline = 0u64;
        for record in &records {
            let record_size = u64::from(record.compute_size());
            estimated_entry_bytes = estimated_entry_bytes.saturating_add(record_size);
            if rotation_baseline_index.is_some_and(|index| record.index > index) {
                estimated_entry_bytes_after_baseline =
                    estimated_entry_bytes_after_baseline.saturating_add(record_size);
            }
        }
        let estimated_size = usize::try_from(estimated_entry_bytes).unwrap_or(usize::MAX);
        let buffered = self.regions.get_mut(&region_id).unwrap();
        if buffered.entries.is_empty() {
            buffered.entries = records;
        } else {
            buffered.entries.extend(records);
        }
        buffered
            .progress
            .stage_entries(exported_index, dependencies, estimated_entry_bytes);
        buffered.progress.estimated_size = buffered
            .progress
            .estimated_size
            .saturating_add(estimated_size);
        self.estimated_size = self.estimated_size.saturating_add(estimated_size);
        estimated_entry_bytes_after_baseline
    }

    fn advance(
        &mut self,
        advance: ExportAdvance,
        rotation_baseline_index: Option<u64>,
        fetch: impl FnOnce(u64, u64) -> Result<FetchedEntries>,
    ) -> Result<AdvanceResult> {
        let progress = &self.regions.get(&advance.region_id).unwrap().progress;
        let mut dependencies = progress
            .state
            .dependency_objects
            .iter()
            .map(|dependency| (dependency.file_type, dependency.file_id))
            .collect::<BTreeSet<_>>();
        let previous_exported_index = progress.state.exported_index;
        let mut has_flush = false;
        let mut estimated_entry_bytes_after_baseline = 0;
        let mut dependencies_after_baseline = Vec::new();

        if previous_exported_index < advance.commit_index {
            let low = previous_exported_index + 1;
            let high = advance.commit_index + 1;
            let fetched = fetch(low, high)?;
            has_flush = fetched.has_flush;
            dependencies_after_baseline = fetched.dependencies_after_baseline;
            for dependency in fetched.dependencies {
                dependencies.insert((dependency.file_type, dependency.file_id));
            }
            estimated_entry_bytes_after_baseline = self.stage_entries(
                advance.region_id,
                fetched.records,
                advance.commit_index,
                to_dependencies(dependencies),
                rotation_baseline_index,
            );
        }
        Ok(AdvanceResult {
            has_flush,
            previous_exported_index,
            estimated_entry_bytes_after_baseline,
            dependencies_after_baseline,
        })
    }

    fn remove_region(&mut self, region_id: u64) {
        let buffered = self.regions.remove(&region_id).unwrap();
        self.estimated_size -= buffered.progress.estimated_size;
    }

    fn inherit_published_state(&mut self, published: &RegionExportProgress) {
        let Some(progress) = self
            .regions
            .get_mut(&published.state.region_id)
            .map(|buffered| &mut buffered.progress)
            .filter(|progress| {
                progress.peer_id == published.peer_id
                    && export_state_matches_state(&progress.state, &published.state)
                    && progress.state.exported_index >= published.state.exported_index
            })
        else {
            return;
        };
        progress.state.base_segment_id = published.state.base_segment_id;
        progress.state.end_segment_id = published.state.end_segment_id;
    }

    fn discard_rejected_state(&mut self, rejected: &RegionExportProgress) {
        let should_discard = self
            .regions
            .get(&rejected.state.region_id)
            .is_some_and(|buffered| {
                let progress = &buffered.progress;
                progress.peer_id == rejected.peer_id
                    && export_state_matches_state(&progress.state, &rejected.state)
            });
        if !should_discard {
            return;
        }
        self.remove_region(rejected.state.region_id);
    }

    fn rotate_baseline(
        &mut self,
        baseline: RaftLogBaseline,
        previous_exported_index: u64,
        estimated_entry_bytes_after_baseline: u64,
        dependencies_after_baseline: Vec<FileDependency>,
    ) -> bool {
        let region_id = baseline.region_id;
        if baseline.index < previous_exported_index {
            return false;
        }

        // Keep all staged entries. Because the baseline has caught up with the log
        // tail from before this Advance, the current batch contains every entry
        // needed on both sides of the baseline. Older baselines remain valid in
        // the segment; restore selects the greatest eligible baseline index.
        let baseline_size = baseline.compute_size() as usize;
        let buffered = self.regions.get_mut(&region_id).unwrap();
        buffered.progress.estimated_size = buffered
            .progress
            .estimated_size
            .saturating_add(baseline_size);
        buffered.progress.stage_rotated_baseline(
            estimated_entry_bytes_after_baseline,
            dependencies_after_baseline,
        );
        buffered.baselines.push(baseline);
        self.estimated_size = self.estimated_size.saturating_add(baseline_size);
        true
    }

    fn freeze(&mut self) -> StagedSegmentState {
        let cluster_id = self.cluster_id;
        let new_segment = || {
            let mut segment = RaftEntrySegment::new();
            segment.version = RAFT_ENTRY_SEGMENT_VERSION;
            segment.cluster_id = cluster_id;
            segment
        };
        let mut segment = new_segment();
        let mut entry_segments = BTreeMap::new();
        let mut states = HashMap::new();
        for (&region_id, buffered) in &mut self.regions {
            if buffered.progress.estimated_size == 0 {
                debug_assert!(buffered.baselines.is_empty() && buffered.entries.is_empty());
                continue;
            }
            append_repeated(
                &mut segment.baselines,
                std::mem::take(&mut buffered.baselines),
            );
            if !buffered.entries.is_empty() {
                let entry_segment = entry_segments
                    .entry(buffered.keyspace_id)
                    .or_insert_with(&new_segment);
                append_repeated(
                    &mut entry_segment.entries,
                    std::mem::take(&mut buffered.entries),
                );
            }
            states.insert(region_id, buffered.progress.clone());
            buffered.progress.baseline_staged = false;
            buffered.progress.estimated_size = 0;
        }
        self.estimated_size = 0;
        StagedSegmentState {
            segment,
            entry_segments,
            states,
        }
    }
}

pub(crate) struct StagedSegmentState {
    segment: RaftEntrySegment,
    entry_segments: BTreeMap<u32, RaftEntrySegment>,
    states: HashMap<u64, RegionExportProgress>,
}

impl StagedSegmentState {
    fn complete_states(&self, segment_id: u64) -> Vec<RegionExportProgress> {
        let mut completed = Vec::with_capacity(self.states.len());
        for staged in self.states.values() {
            let mut state = staged.state.clone();
            if staged.baseline_staged {
                state.base_segment_id = segment_id;
            }
            state.end_segment_id = segment_id;
            completed.push(RegionExportProgress {
                peer_id: staged.peer_id,
                state,
                baseline_staged: false,
                estimated_size: staged.estimated_size,
            });
        }
        completed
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

fn export_state_matches_state(left: &RegionExportState, right: &RegionExportState) -> bool {
    left.region_id == right.region_id
        && left.epoch_version == right.epoch_version
        && left.start_key == right.start_key
        && left.end_key == right.end_key
}

pub(crate) fn export_state_is_valid(
    state: &RegionExportState,
    region: &kvproto::metapb::Region,
    min_index: u64,
) -> bool {
    state.base_segment_id != 0
        && state.end_segment_id >= state.base_segment_id
        && state.exported_index >= min_index
        && export_state_matches_region(state, region)
}

pub(crate) fn write_export_state(
    wb: &mut rfengine::WriteBatch,
    peer_id: u64,
    state: &RegionExportState,
) -> Result<()> {
    let keyspace_id = ApiV2::get_u32_keyspace_id_by_key(&state.start_key).unwrap_or_default();
    wb.set_state(
        peer_id,
        state.region_id,
        keyspace_id,
        RAFT_LOG_EXPORT_STATE_KEY,
        &state.write_to_bytes()?,
    );
    Ok(())
}

pub(crate) fn apply_export_state(
    raft: &rfengine::RfEngine,
    peer_id: u64,
    state: &RegionExportState,
) -> Result<()> {
    let mut wb = rfengine::WriteBatch::new();
    write_export_state(&mut wb, peer_id, state)?;
    let timer = NATIVE_BR_RAFT_LOG_EXPORT_RFENGINE_WRITE_DURATION_SECONDS.start_timer();
    raft.apply(&wb);
    timer.observe_duration();
    Ok(())
}

#[derive(Clone)]
struct RaftLogExportResources {
    raft: rfengine::RfEngine,
    dfs: Arc<dyn Dfs>,
    pd: Arc<dyn PdClient>,
    encryption_key_manager: Arc<cloud_encryption::EncryptionKeyManager>,
    master_key: cloud_encryption::MasterKey,
    compression_type: rfengine::CompressionType,
}

impl RaftLogExportResources {
    fn fetch_entries(
        &self,
        peer_id: u64,
        region: &kvproto::metapb::Region,
        shard_meta: &ShardMeta,
        low: u64,
        high: u64,
        rotation_baseline_index: Option<u64>,
    ) -> Result<FetchedEntries> {
        let mut entries = Vec::new();
        self.raft
            .fetch_raft_entries_to(peer_id, low, high, None, &mut entries, None)?;
        let tag = PeerTag::new(
            self.raft.get_engine_id(),
            RegionIdVer::new(region.id, region.get_region_epoch().version),
        );
        let mut encryption_state = encryption_state_from_shard_properties(
            &shard_meta.get_properties_pb(),
            self.encryption_key_manager.clone(),
            &self.master_key,
            Some(shard_meta.range.keyspace_id),
        );
        let mut dependencies = BTreeSet::new();
        let mut dependencies_after_baseline = BTreeSet::new();
        let mut decryption_buf = Vec::new();
        let mut records = Vec::with_capacity(entries.len());
        let mut has_flush = false;
        for entry in &entries {
            let metadata =
                entry_export_metadata(tag, entry, &mut encryption_state, &mut decryption_buf)?;
            for dependency in metadata.dependencies {
                let dependency = (dependency.file_type, dependency.file_id);
                dependencies.insert(dependency);
                if rotation_baseline_index.is_some_and(|index| entry.index > index) {
                    dependencies_after_baseline.insert(dependency);
                }
            }
            has_flush |= metadata.has_flush;
            records.push(record_entry(region.id, entry));
        }
        Ok(FetchedEntries {
            records,
            dependencies: to_dependencies(dependencies),
            dependencies_after_baseline: to_dependencies(dependencies_after_baseline),
            has_flush,
        })
    }
}

pub(crate) enum PublishOutcome {
    Published {
        applied: Vec<RegionExportProgress>,
        rejected: Vec<RegionExportProgress>,
    },
    Failed {
        staged_segment: StagedSegmentState,
        error: crate::Error,
    },
}

struct PublishLifecycle {
    callbacks: Vec<Callback<Result<()>>>,
    // Advances can stage another buffer while this lifecycle publishes its frozen
    // segment. These callbacks must wait for that buffer so ExportCommittedLogs
    // covers every requested commit index.
    next_export_callbacks: Vec<Callback<Result<()>>>,
    retry: Option<StagedSegmentState>,
}

fn finish_export_callbacks(
    callbacks: impl IntoIterator<Item = Callback<Result<()>>>,
    error: Option<&str>,
) {
    for callback in callbacks {
        if let Some(error) = error {
            callback(Err(box_err!("{}", error)));
        } else {
            callback(Ok(()));
        }
    }
}

pub(crate) struct RaftLogExportRunner {
    resources: RaftLogExportResources,
    scheduler: RaftLogExportScheduler,
    segment_target_size: usize,
    max_entry_bytes_per_baseline: Option<u64>,
    progress_buffer: ProgressBuffer,
    publish: Option<PublishLifecycle>,
    router: RaftRouter,
}

impl RaftLogExportRunner {
    pub(crate) fn new(
        raft: rfengine::RfEngine,
        kv: kvengine::Engine,
        dfs: Arc<dyn Dfs>,
        pd: Arc<dyn PdClient>,
        cluster_id: u64,
        segment_target_size: usize,
        compression_type: rfengine::CompressionType,
        max_entry_bytes_per_baseline: Option<u64>,
        scheduler: RaftLogExportScheduler,
        router: RaftRouter,
    ) -> Self {
        assert!(segment_target_size > 0);
        let encryption_key_manager = kv.get_encryption_key_manager();
        let master_key = kv.get_master_key();
        Self {
            resources: RaftLogExportResources {
                raft,
                dfs,
                pd,
                encryption_key_manager,
                master_key,
                compression_type,
            },
            scheduler,
            segment_target_size,
            max_entry_bytes_per_baseline,
            progress_buffer: ProgressBuffer::new(cluster_id),
            publish: None,
            router,
        }
    }

    fn baseline_from_shard_meta(
        region: &kvproto::metapb::Region,
        shard_meta: &ShardMeta,
    ) -> Result<RaftLogBaseline> {
        let snapshot_data = encode_snap_data(region, &shard_meta.to_change_set());
        baseline_from_snapshot(snapshot_data)
    }

    fn create_baseline(
        &mut self,
        region: &kvproto::metapb::Region,
        shard_meta: &ShardMeta,
    ) -> Result<()> {
        let baseline = Self::baseline_from_shard_meta(region, shard_meta)?;
        self.progress_buffer.stage_baseline(region, baseline);
        NATIVE_BR_RAFT_LOG_EXPORT_BASELINE_COUNTER.inc();
        Ok(())
    }

    fn rotate_baseline(
        &mut self,
        region: &kvproto::metapb::Region,
        shard_meta: &ShardMeta,
        advance_result: AdvanceResult,
    ) -> Result<()> {
        let baseline = Self::baseline_from_shard_meta(region, shard_meta)?;
        if self.progress_buffer.rotate_baseline(
            baseline,
            advance_result.previous_exported_index,
            advance_result.estimated_entry_bytes_after_baseline,
            advance_result.dependencies_after_baseline,
        ) {
            NATIVE_BR_RAFT_LOG_EXPORT_BASELINE_COUNTER.inc();
        }
        Ok(())
    }

    fn advance_region(
        &mut self,
        advance: ExportAdvance,
        region: &kvproto::metapb::Region,
        shard_meta: &ShardMeta,
    ) -> Result<AdvanceResult> {
        let rotation_baseline_index = self
            .max_entry_bytes_per_baseline
            .map(|_| shard_meta.data_sequence);
        let resources = &self.resources;
        self.progress_buffer
            .advance(advance, rotation_baseline_index, |low, high| {
                resources.fetch_entries(
                    advance.peer_id,
                    region,
                    shard_meta,
                    low,
                    high,
                    rotation_baseline_index,
                )
            })
    }

    fn prepare_export(&mut self, advance: ExportAdvance) {
        #[allow(clippy::result_large_err)]
        let result: Result<()> = (|| {
            let truncated_index = self
                .resources
                .raft
                .get_truncated_index(advance.peer_id)
                .unwrap_or_default();
            let Some(shard_meta) =
                load_export_shard_meta(&self.resources.raft, advance, truncated_index)
            else {
                return Ok(());
            };
            let region = region_from_shard_meta(&shard_meta);
            self.progress_buffer.load(
                &self.resources.raft,
                advance,
                &region,
                shard_meta.range.keyspace_id,
                truncated_index,
            )?;
            let progress = &self
                .progress_buffer
                .regions
                .get(&advance.region_id)
                .unwrap()
                .progress;
            let has_baseline = progress.has_baseline();
            if has_baseline && progress.state.exported_index >= advance.commit_index {
                return Ok(());
            }
            if !has_baseline {
                self.create_baseline(&region, &shard_meta)?;
            }
            let advance_result = self.advance_region(advance, &region, &shard_meta)?;
            let progress = &self
                .progress_buffer
                .regions
                .get(&advance.region_id)
                .unwrap()
                .progress;
            if has_baseline
                && advance_result.has_flush
                && progress.should_rotate_baseline(self.max_entry_bytes_per_baseline)
            {
                self.rotate_baseline(&region, &shard_meta, advance_result)?;
            }
            Ok(())
        })();

        if let Err(err) = result {
            error!("raft log export prepare failed";
                "region_id" => advance.region_id,
                "peer_id" => advance.peer_id,
                "target_index" => advance.commit_index,
                "err" => ?err);
        }
    }

    fn start_publish(&mut self, callbacks: Vec<Callback<Result<()>>>) {
        let staged_segment = self.progress_buffer.freeze();
        self.publish = Some(PublishLifecycle {
            callbacks,
            next_export_callbacks: Vec::new(),
            retry: None,
        });
        self.spawn_publish(staged_segment);
    }

    fn spawn_publish(&self, staged_segment: StagedSegmentState) {
        let resources = self.resources.clone();
        let router = self.router.clone();
        let scheduler = self.scheduler.clone();
        let runtime = resources.dfs.get_runtime().handle().clone();
        let job = runtime.spawn(async move {
            let result = match publish_staged_segment(resources, staged_segment).await {
                Ok(completed) => install_published_states(router, completed).await,
                Err((staged_segment, error)) => PublishOutcome::Failed {
                    staged_segment,
                    error,
                },
            };
            if let Err(err) = scheduler.schedule_force(RaftLogExportTask::PublishFinished(result)) {
                error!("failed to finish raft log export publish job"; "err" => ?err);
            }
        });
        drop(job);
    }

    fn handle_publish_result(&mut self, outcome: PublishOutcome) {
        let mut publish = self
            .publish
            .take()
            .expect("raft log export publish lifecycle is missing");
        let (applied, rejected) = match outcome {
            PublishOutcome::Published { applied, rejected } => (applied, rejected),
            PublishOutcome::Failed {
                staged_segment,
                error,
            } => {
                let error_message = error.to_string();
                error!("raft log export publish job failed"; "err" => %error_message);
                let callbacks = std::mem::take(&mut publish.callbacks);
                publish.retry = Some(staged_segment);
                self.publish = Some(publish);
                finish_export_callbacks(callbacks, Some(&error_message));
                return;
            }
        };

        for applied in &applied {
            self.progress_buffer.inherit_published_state(applied);
        }
        for rejected in &rejected {
            self.progress_buffer.discard_rejected_state(rejected);
        }
        finish_export_callbacks(publish.callbacks, None);

        let next_export_callbacks = publish.next_export_callbacks;
        if next_export_callbacks.is_empty() {
            if self.progress_buffer.is_full(self.segment_target_size) {
                self.start_publish(Vec::new());
            }
            return;
        }
        if self.progress_buffer.is_empty() {
            finish_export_callbacks(next_export_callbacks, None);
            return;
        }
        self.start_publish(next_export_callbacks);
    }

    fn advance_export(&mut self, advance: ExportAdvance) {
        self.prepare_export(advance);
        if self.publish.is_none() && self.progress_buffer.is_full(self.segment_target_size) {
            self.start_publish(Vec::new());
        }
    }

    fn export_committed_logs(
        &mut self,
        advances: Vec<ExportAdvance>,
        callback: Callback<Result<()>>,
    ) {
        for advance in advances {
            self.advance_export(advance);
        }
        if let Some(publish) = &mut self.publish {
            if self.progress_buffer.is_empty() {
                publish.callbacks.push(callback);
            } else {
                publish.next_export_callbacks.push(callback);
            }
        } else if self.progress_buffer.is_empty() {
            callback(Ok(()));
        } else {
            self.start_publish(vec![callback]);
        }
    }
}

impl Runnable for RaftLogExportRunner {
    type Task = RaftLogExportTask;

    fn run(&mut self, task: RaftLogExportTask) {
        match task {
            RaftLogExportTask::PublishFinished(result) => self.handle_publish_result(result),
            RaftLogExportTask::Advance(advance) => self.advance_export(advance),
            RaftLogExportTask::ExportCommittedLogs(advances, callback) => {
                self.export_committed_logs(advances, callback)
            }
        }
    }

    fn shutdown(&mut self) {
        if let Some(publish) = self.publish.take() {
            for callback in publish
                .callbacks
                .into_iter()
                .chain(publish.next_export_callbacks)
            {
                callback(Err(box_err!("raft log export worker stopped")));
            }
        }
        info!("raft log export worker stopped";
            "staged_regions" => self.progress_buffer.regions.len());
    }
}

impl RunnableWithTimer for RaftLogExportRunner {
    fn on_timeout(&mut self) {
        let retry = self
            .publish
            .as_mut()
            .and_then(|publish| publish.retry.take());
        if let Some(staged_segment) = retry {
            self.spawn_publish(staged_segment);
        }
    }

    fn get_interval(&self) -> Duration {
        RETRY_INTERVAL
    }
}

fn region_from_shard_meta(shard_meta: &ShardMeta) -> kvproto::metapb::Region {
    let mut region = kvproto::metapb::Region::default();
    region.id = shard_meta.id;
    region.mut_region_epoch().version = shard_meta.ver;
    region.start_key = encode_bytes_maybe_empty(&shard_meta.range.outer_start);
    if shard_meta.range.outer_end.as_ref() != kvengine::GLOBAL_SHARD_END_KEY {
        region.end_key = encode_bytes(&shard_meta.range.outer_end);
    }
    region
}

fn invalid_state(region: &kvproto::metapb::Region, truncated_index: u64) -> RegionExportState {
    let mut state = RegionExportState::new();
    state.region_id = region.id;
    state.exported_index = truncated_index;
    state.epoch_version = region.get_region_epoch().version;
    state.start_key = region.start_key.clone();
    state.end_key = region.end_key.clone();
    state
}

fn load_export_shard_meta(
    raft: &rfengine::RfEngine,
    advance: ExportAdvance,
    truncated_index: u64,
) -> Option<ShardMeta> {
    let Some(shard_meta) = load_engine_meta(raft, raft.get_engine_id(), advance.peer_id) else {
        error!("raft log export prepare failed";
            "region_id" => advance.region_id,
            "peer_id" => advance.peer_id,
            "target_index" => advance.commit_index,
            "truncated_index" => truncated_index,
            "reason" => "engine_meta_missing",
            "err" => "raft log export shard metadata is not ready");
        return None;
    };

    // RfEngine exposes a write batch in memory before its I/O worker persists
    // it. Wait for the Advance that makes every referenced file durable.
    let initial_flushed = shard_meta.initial_flushed();
    let reason = if !initial_flushed {
        Some("not_initial_flushed")
    } else if shard_meta.seq > advance.commit_index {
        Some("shard_meta_seq_ahead_of_commit")
    } else if shard_meta.data_sequence > advance.commit_index {
        Some("data_sequence_ahead_of_commit")
    } else {
        None
    };
    if let Some(reason) = reason {
        error!("raft log export prepare failed";
            "region_id" => advance.region_id,
            "peer_id" => advance.peer_id,
            "target_index" => advance.commit_index,
            "truncated_index" => truncated_index,
            "shard_region_id" => shard_meta.id,
            "shard_meta_seq" => shard_meta.seq,
            "data_sequence" => shard_meta.data_sequence,
            "initial_flushed" => initial_flushed,
            "reason" => reason,
            "err" => "raft log export shard metadata is not ready");
        return None;
    }
    Some(shard_meta)
}

async fn install_published_states(
    router: RaftRouter,
    completed: Vec<RegionExportProgress>,
) -> PublishOutcome {
    let mut pending = Vec::with_capacity(completed.len());
    for progress in completed {
        let (tx, rx) = tokio::sync::oneshot::channel();
        router.send_casual_msg(
            progress.state.region_id,
            CasualMessage::RaftLogExportState {
                peer_id: progress.peer_id,
                state: progress.state.clone(),
                callback: Box::new(move |applied| {
                    let _ = tx.send(applied);
                }),
            },
        );
        pending.push((progress, rx));
    }

    let mut applied = Vec::with_capacity(pending.len());
    let mut rejected = Vec::new();
    for (progress, result) in pending {
        if result.await.unwrap_or(false) {
            applied.push(progress);
        } else {
            rejected.push(progress);
        }
    }
    PublishOutcome::Published { applied, rejected }
}

async fn publish_staged_segment(
    resources: RaftLogExportResources,
    mut staged_segment: StagedSegmentState,
) -> std::result::Result<Vec<RegionExportProgress>, (StagedSegmentState, crate::Error)> {
    let result = async {
        assign_segment_ids(resources.pd.as_ref(), &mut staged_segment).await?;
        let segment_id = staged_segment.segment.segment_id;
        staged_segment.segment.segment_data.clear();
        for (keyspace_id, entry_segment) in &mut staged_segment.entry_segments {
            let compression_type = resources.compression_type;
            let data_file_id = publish_segment_object(
                &resources,
                entry_segment,
                FileType::RaftLogSegmentData,
                compression_type,
            )
            .await?;
            let mut data_file = RaftEntrySegmentDataFile::new();
            data_file.id = data_file_id;
            data_file.compression_type = compression_type.to();
            let mut segment_data = RaftEntrySegmentData::new();
            segment_data.keyspace_id = *keyspace_id;
            segment_data.data_files.push(data_file);
            staged_segment.segment.segment_data.push(segment_data);
        }
        publish_segment_object(
            &resources,
            &mut staged_segment.segment,
            FileType::RaftLogSegment,
            rfengine::CompressionType::NoCompression,
        )
        .await?;

        Ok(staged_segment.complete_states(segment_id))
    }
    .await;

    result.map_err(|error| (staged_segment, error))
}

async fn publish_segment_object(
    resources: &RaftLogExportResources,
    segment: &mut RaftEntrySegment,
    file_type: FileType,
    compression_type: rfengine::CompressionType,
) -> Result<u64> {
    let segment_id = segment.segment_id;
    if segment_id == 0 {
        return Err(box_err!("raft log segment ID is not assigned"));
    }
    let key = resources.dfs.file_key(segment_id, file_type);
    let data = encode_segment_data_file(segment, compression_type)?;
    let physical_size = data.len();
    resources
        .dfs
        .put_object(key.clone(), data, key)
        .await
        .map_err(|err| -> crate::Error { box_err!(err) })?;
    NATIVE_BR_RAFT_LOG_EXPORT_SEGMENT_PHYSICAL_BYTES.observe(physical_size as f64);
    Ok(segment_id)
}

async fn assign_segment_ids(
    pd: &dyn PdClient,
    staged_segment: &mut StagedSegmentState,
) -> Result<()> {
    let unassigned_count = usize::from(staged_segment.segment.segment_id == 0)
        + staged_segment
            .entry_segments
            .values()
            .filter(|segment| segment.segment_id == 0)
            .count();
    if unassigned_count == 0 {
        return Ok(());
    }
    let count = u32::try_from(unassigned_count)
        .map_err(|_| -> crate::Error { box_err!("too many raft log segment data files") })?;
    let last_id = pd.batch_get_tso(count).await?.into_inner();
    let mut next_id = last_id
        .checked_sub(u64::from(count - 1))
        .ok_or_else(|| -> crate::Error { box_err!("invalid raft log segment ID batch") })?;
    if staged_segment.segment.segment_id == 0 {
        staged_segment.segment.segment_id = next_id;
        next_id += 1;
    }
    for segment in staged_segment.entry_segments.values_mut() {
        if segment.segment_id == 0 {
            segment.segment_id = next_id;
            next_id += 1;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc, Mutex,
        mpsc::{Receiver, Sender},
    };

    use async_trait::async_trait;
    use kvengine::dfs::{self, InMemFs, Options};
    use kvenginepb::ChangeSet;
    use kvproto::metapb::{Region, RegionEpoch};
    use test_pd_client::TestPdClient;

    use super::*;
    use crate::store::{
        RAFT_INIT_LOG_INDEX,
        peer_storage::{encode_snap_data, write_engine_meta},
        tests::new_test_engines,
    };

    fn test_router(raft: rfengine::RfEngine) -> RaftRouter {
        let (peer_sender, peer_receiver) = crate::raft_router_peer_channel(0);
        std::thread::spawn(move || {
            while let Ok((_, message)) = peer_receiver.recv() {
                if let crate::store::PeerMsg::CasualMessage(CasualMessage::RaftLogExportState {
                    peer_id,
                    state,
                    callback,
                }) = *message
                {
                    callback(apply_export_state(&raft, peer_id, &state).is_ok());
                }
            }
        });
        RaftRouter::new(peer_sender, tikv_util::mpsc::unbounded().0)
    }

    enum PublishEvent {
        PutStarted,
        ExportFinished(Result<()>),
    }

    struct ControlledPutDfs {
        inner: InMemFs,
        events: Sender<PublishEvent>,
        put_permits: Mutex<Receiver<bool>>,
    }

    impl ControlledPutDfs {
        fn new(events: Sender<PublishEvent>) -> (Self, Sender<bool>) {
            let (put_permits_tx, put_permits_rx) = std::sync::mpsc::channel();
            (
                Self {
                    inner: InMemFs::new(),
                    events,
                    put_permits: Mutex::new(put_permits_rx),
                },
                put_permits_tx,
            )
        }
    }

    #[async_trait]
    impl Dfs for ControlledPutDfs {
        async fn exists(&self, file_id: u64, opts: Options) -> dfs::Result<bool> {
            self.inner.exists(file_id, opts).await
        }

        async fn size(&self, file_id: u64, opts: Options) -> dfs::Result<u64> {
            self.inner.size(file_id, opts).await
        }

        async fn read_file(&self, file_id: u64, opts: Options) -> dfs::Result<Bytes> {
            self.inner.read_file(file_id, opts).await
        }

        async fn create(&self, file_id: u64, data: Bytes, opts: Options) -> dfs::Result<()> {
            self.inner.create(file_id, data, opts).await
        }

        async fn remove(&self, file_id: u64, file_len: Option<u64>, opts: Options) {
            self.inner.remove(file_id, file_len, opts).await;
        }

        async fn permanently_remove(&self, file_id: u64, opts: Options) -> dfs::Result<()> {
            self.inner.permanently_remove(file_id, opts).await
        }

        fn get_runtime(&self) -> &tokio::runtime::Runtime {
            self.inner.get_runtime()
        }

        fn get_prefix(&self) -> String {
            self.inner.get_prefix()
        }

        async fn put_object(&self, key: String, data: Bytes, file_name: String) -> dfs::Result<()> {
            let _ = self.events.send(PublishEvent::PutStarted);
            self.put_permits
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(5))
                .map_err(|err| dfs::Error::Other(format!("timed out waiting for PUT: {err}")))?
                .then_some(())
                .ok_or_else(|| dfs::Error::Other("injected PUT failure".to_owned()))?;
            self.inner.put_object(key, data, file_name).await
        }
    }

    fn test_dependency(file_type: FileType, file_id: u64) -> FileDependency {
        to_dependencies(BTreeSet::from([dependency(file_type, file_id)]))
            .pop()
            .unwrap()
    }

    fn wait_export_state(
        raft: &rfengine::RfEngine,
        peer_id: u64,
        predicate: impl Fn(&RegionExportState) -> bool,
    ) -> RegionExportState {
        for _ in 0..500 {
            if let Some(state) = load_export_state(raft, peer_id).unwrap() {
                if predicate(&state) {
                    return state;
                }
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        panic!("timed out waiting for raft log export state");
    }

    fn load_entry_segment(
        dfs: &InMemFs,
        segment: &RaftEntrySegment,
        keyspace_id: u32,
    ) -> RaftEntrySegment {
        let segment_data = segment
            .segment_data
            .iter()
            .find(|data| data.keyspace_id == keyspace_id)
            .unwrap();
        assert_eq!(segment_data.data_files.len(), 1);
        let data_file = &segment_data.data_files[0];
        let key = dfs.file_key(data_file.id, FileType::RaftLogSegmentData);
        decode_segment_data_file(&dfs.object(&key).unwrap(), data_file.compression_type).unwrap()
    }

    fn buffered_region(peer_id: u64, state: RegionExportState, keyspace_id: u32) -> BufferedRegion {
        BufferedRegion::new(
            RegionExportProgress {
                peer_id,
                state,
                baseline_staged: false,
                estimated_size: 0,
            },
            keyspace_id,
        )
    }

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
        let mut change_set = ChangeSet::default();
        change_set.mut_snapshot().data_sequence = 10;
        let snapshot_data = encode_snap_data(&region, &change_set);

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
            .push(baseline_from_snapshot(snapshot_data).unwrap());
        segment.entries.push(record_entry(7, &entry));
        let encoded = encode_segment(&mut segment).unwrap();
        let decoded = decode_segment(&encoded).unwrap();
        assert_eq!(decoded.segment_id, 42);
        assert_eq!(decoded.cluster_id, 7);
        assert_eq!(restore_entry(&decoded.entries[0]), entry);

        segment.version = RAFT_ENTRY_SEGMENT_VERSION + 1;
        decode_segment(&encode_segment(&mut segment).unwrap()).unwrap_err();

        let mut corrupted = encoded.to_vec();
        *corrupted.last_mut().unwrap() ^= 1;
        decode_segment(&corrupted).unwrap_err();
    }

    #[test]
    fn test_segment_data_file_compression_round_trip() {
        let mut segment = RaftEntrySegment::new();
        segment.version = RAFT_ENTRY_SEGMENT_VERSION;
        segment.segment_id = 42;
        segment.cluster_id = 7;
        let mut entry = RaftEntryRecord::new();
        entry.region_id = 1;
        entry.index = 10;
        entry.data = vec![7; 4096];
        segment.entries.push(entry);

        let uncompressed =
            encode_segment_data_file(&mut segment, rfengine::CompressionType::NoCompression)
                .unwrap();
        let compressed =
            encode_segment_data_file(&mut segment, rfengine::CompressionType::Lz4Compression)
                .unwrap();
        assert!(compressed.len() < uncompressed.len());

        for (data, compression_type) in [
            (uncompressed, rfengine::CompressionType::NoCompression),
            (compressed, rfengine::CompressionType::Lz4Compression),
        ] {
            let decoded = decode_segment_data_file(&data, compression_type.to()).unwrap();
            assert_eq!(decoded.entries.len(), 1);
            assert_eq!(decoded.entries[0].data, vec![7; 4096]);
        }
        decode_segment_data_file(&[], 2).unwrap_err();
    }

    #[test]
    fn test_segment_object_key_has_no_cluster_id_prefix() {
        let dfs = InMemFs::new();
        assert_eq!(
            dfs.file_key(42, FileType::RaftLogSegment),
            "in_mem_fs/raft_log/segments/000000000000002a.segment"
        );
        assert_eq!(
            dfs.file_key(42, FileType::RaftLogSegmentData),
            "in_mem_fs/raft_log/segment_data/000000000000002a.data"
        );
    }

    #[test]
    fn test_progress_buffer_merges_regions() {
        let mut progress_buffer = ProgressBuffer::new(7);

        let mut baseline = RaftLogBaseline::new();
        baseline.region_id = 1;
        baseline.index = 10;
        let mut first_region = Region::default();
        first_region.id = 1;
        let mut first_state = RegionExportState::new();
        first_state.region_id = 1;
        first_state.exported_index = 10;
        progress_buffer
            .regions
            .insert(first_state.region_id, buffered_region(11, first_state, 10));
        progress_buffer.stage_baseline(&first_region, baseline);

        let mut first_entry = Entry::default();
        first_entry.index = 11;
        let first_record = record_entry(first_region.id, &first_entry);
        let first_entry_bytes = u64::from(first_record.compute_size());
        progress_buffer.stage_entries(
            first_region.id,
            vec![first_record],
            first_entry.index,
            Vec::new(),
            None,
        );

        let mut second_state = RegionExportState::new();
        second_state.region_id = 2;
        second_state.base_segment_id = 8;
        let mut second_entry = Entry::default();
        second_entry.index = 20;
        let second_record = record_entry(second_state.region_id, &second_entry);
        let second_entry_bytes = u64::from(second_record.compute_size());
        second_state.exported_index = second_entry.index;
        progress_buffer.regions.insert(
            second_state.region_id,
            buffered_region(22, second_state, 20),
        );
        progress_buffer.stage_entries(2, vec![second_record], second_entry.index, Vec::new(), None);

        assert_eq!(progress_buffer.regions[&1].baselines.len(), 1);
        assert_eq!(progress_buffer.regions[&1].entries.len(), 1);
        assert_eq!(progress_buffer.regions[&2].entries.len(), 1);
        assert_eq!(progress_buffer.regions.len(), 2);

        let frozen = progress_buffer.freeze();
        assert!(progress_buffer.regions[&1].baselines.is_empty());
        assert!(progress_buffer.regions[&1].entries.is_empty());
        assert!(progress_buffer.regions[&2].entries.is_empty());
        assert_eq!(frozen.segment.baselines.len(), 1);
        assert_eq!(frozen.entry_segments.len(), 2);
        assert_eq!(frozen.entry_segments[&10].entries.len(), 1);
        assert_eq!(frozen.entry_segments[&20].entries.len(), 1);
        assert_eq!(progress_buffer.regions.len(), 2);
        assert_eq!(
            progress_buffer.regions[&1].progress.state.exported_index,
            11
        );
        assert_eq!(
            progress_buffer.regions[&1]
                .progress
                .state
                .estimated_entry_bytes_since_baseline,
            first_entry_bytes
        );
        assert!(!frozen.states[&1].should_rotate_baseline(None));
        assert!(!frozen.states[&1].should_rotate_baseline(Some(first_entry_bytes)));
        assert!(frozen.states[&1].should_rotate_baseline(Some(0)));
        let mut completed = frozen
            .complete_states(42)
            .into_iter()
            .map(|completed| {
                (
                    completed.state.region_id,
                    completed.peer_id,
                    completed.state.base_segment_id,
                    completed.state.end_segment_id,
                    completed.state.exported_index,
                    completed.state.estimated_entry_bytes_since_baseline,
                )
            })
            .collect::<Vec<_>>();
        completed.sort_unstable();
        assert_eq!(
            completed,
            vec![
                (1, 11, 42, 42, 11, first_entry_bytes),
                (2, 22, 8, 42, 20, second_entry_bytes)
            ]
        );
    }

    #[test]
    fn test_rotate_baseline_preserves_older_baselines_and_entries() {
        let mut progress_buffer = ProgressBuffer::new(7);
        let mut state = RegionExportState::new();
        state.region_id = 1;
        state.base_segment_id = 8;
        state.end_segment_id = 8;
        state.exported_index = 12;
        state.estimated_entry_bytes_since_baseline = 100;
        state
            .dependency_objects
            .push(test_dependency(FileType::TxnChunk, 1));

        let records = (11..=12)
            .map(|index| {
                let mut entry = Entry::default();
                entry.index = index;
                record_entry(state.region_id, &entry)
            })
            .collect::<Vec<_>>();
        let records_size = records
            .iter()
            .map(|record| record.compute_size() as usize)
            .sum::<usize>();
        let suffix_size = u64::from(records[1].compute_size());
        let mut older_baseline = RaftLogBaseline::new();
        older_baseline.region_id = 1;
        older_baseline.index = 10;
        let staged_size = records_size + older_baseline.compute_size() as usize;
        progress_buffer.estimated_size = staged_size;
        let mut buffered = buffered_region(1, state, 10);
        buffered.progress.baseline_staged = true;
        buffered.progress.estimated_size = staged_size;
        buffered.baselines.push(older_baseline);
        buffered.entries = records.clone();
        progress_buffer
            .regions
            .insert(buffered.progress.state.region_id, buffered);

        let mut baseline = RaftLogBaseline::new();
        baseline.region_id = 1;
        baseline.index = 11;
        assert!(progress_buffer.rotate_baseline(
            baseline,
            10,
            suffix_size,
            vec![test_dependency(FileType::Sst, 2)],
        ));
        assert_eq!(progress_buffer.regions[&1].entries.as_slice(), records);
        assert_eq!(progress_buffer.regions[&1].baselines.len(), 2);
        assert_eq!(progress_buffer.regions[&1].baselines[0].index, 10);
        assert_eq!(progress_buffer.regions[&1].baselines[1].index, 11);
        let progress = &progress_buffer.regions[&1].progress;
        assert_eq!(progress.state.exported_index, 12);
        assert_eq!(
            progress.state.estimated_entry_bytes_since_baseline,
            suffix_size
        );
        assert_eq!(
            progress.state.dependency_objects.as_ref(),
            [test_dependency(FileType::Sst, 2)]
        );

        let baselines = progress_buffer.regions[&1].baselines.clone();
        let entries = progress_buffer.regions[&1].entries.clone();
        let mut lagging_baseline = RaftLogBaseline::new();
        lagging_baseline.region_id = 1;
        lagging_baseline.index = 9;
        assert!(!progress_buffer.rotate_baseline(lagging_baseline, 12, 0, Vec::new()));
        assert_eq!(progress_buffer.regions[&1].baselines, baselines);
        assert_eq!(progress_buffer.regions[&1].entries, entries);
    }

    #[test]
    fn test_export_committed_logs_publishes_requested_advances() {
        let baseline_count = NATIVE_BR_RAFT_LOG_EXPORT_BASELINE_COUNTER.get();
        let uploaded_segment_count =
            NATIVE_BR_RAFT_LOG_EXPORT_SEGMENT_PHYSICAL_BYTES.get_sample_count();
        let uploaded_segment_bytes =
            NATIVE_BR_RAFT_LOG_EXPORT_SEGMENT_PHYSICAL_BYTES.get_sample_sum();
        let rfengine_write_count =
            NATIVE_BR_RAFT_LOG_EXPORT_RFENGINE_WRITE_DURATION_SECONDS.get_sample_count();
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
            1,
            rfengine::CompressionType::Lz4Compression,
            None,
            scheduler.clone(),
            test_router(engines.raft.clone()),
        );
        assert!(worker.start_with_timer(runner));
        let advance = ExportAdvance {
            region_id: 1,
            peer_id: 1,
            commit_index: RAFT_INIT_LOG_INDEX,
        };

        let (result_tx, result_rx) = std::sync::mpsc::channel();
        scheduler
            .schedule_force(RaftLogExportTask::ExportCommittedLogs(
                vec![advance],
                Box::new(move |result| {
                    result_tx.send(result).unwrap();
                }),
            ))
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
        let key = dfs.file_key(state.base_segment_id, FileType::RaftLogSegment);
        let data = dfs.object(&key).unwrap();
        let segment = decode_segment(&data).unwrap();
        assert_eq!(segment.baselines.len(), 1);
        assert_eq!(segment.baselines[0].region_id, advance.region_id);
        assert!(NATIVE_BR_RAFT_LOG_EXPORT_BASELINE_COUNTER.get() > baseline_count);
        assert!(
            NATIVE_BR_RAFT_LOG_EXPORT_SEGMENT_PHYSICAL_BYTES.get_sample_count()
                > uploaded_segment_count
        );
        assert!(
            NATIVE_BR_RAFT_LOG_EXPORT_SEGMENT_PHYSICAL_BYTES.get_sample_sum()
                >= uploaded_segment_bytes + data.len() as f64
        );
        assert!(
            NATIVE_BR_RAFT_LOG_EXPORT_RFENGINE_WRITE_DURATION_SECONDS.get_sample_count()
                > rfengine_write_count
        );
        worker.stop();
    }

    #[test]
    fn test_export_waits_for_staged_advances_behind_active_publish() {
        let (engines, _dir) = new_test_engines();
        let pd = Arc::new(TestPdClient::new(1, false));
        let (event_tx, event_rx) = std::sync::mpsc::channel();
        let (dfs, put_permits) = ControlledPutDfs::new(event_tx.clone());
        let mut worker = tikv_util::worker::LazyWorker::new("test-export-publish-barrier-worker");
        let scheduler = worker.scheduler();
        let runner = RaftLogExportRunner::new(
            engines.raft.clone(),
            engines.kv.clone(),
            Arc::new(dfs),
            pd,
            1,
            256 * 1024 * 1024,
            rfengine::CompressionType::Lz4Compression,
            None,
            scheduler.clone(),
            test_router(engines.raft.clone()),
        );
        assert!(worker.start_with_timer(runner));
        let mut advance = ExportAdvance {
            region_id: 1,
            peer_id: 1,
            commit_index: RAFT_INIT_LOG_INDEX,
        };

        // Start publishing the initial baseline and hold its DFS PUT active.
        scheduler
            .schedule_force(RaftLogExportTask::Advance(advance))
            .unwrap();
        let (initial_export_tx, initial_export_rx) = std::sync::mpsc::channel();
        scheduler
            .schedule_force(RaftLogExportTask::ExportCommittedLogs(
                Vec::new(),
                Box::new(move |result| {
                    initial_export_tx.send(result).unwrap();
                }),
            ))
            .unwrap();
        assert!(matches!(
            event_rx.recv_timeout(Duration::from_secs(5)).unwrap(),
            PublishEvent::PutStarted
        ));

        // Stage a later entry behind the active PUT, then request another export.
        let next_index = RAFT_INIT_LOG_INDEX + 1;
        let mut entry = Entry::default();
        entry.index = next_index;
        entry.term = 1;
        entry.data = b"staged behind active publication".to_vec().into();
        let mut wb = rfengine::WriteBatch::new();
        wb.append_raft_log(advance.peer_id, advance.region_id, 0, &entry);
        engines.raft.write(wb).unwrap();
        advance.commit_index = next_index;
        scheduler
            .schedule_force(RaftLogExportTask::Advance(advance))
            .unwrap();
        scheduler
            .schedule_force(RaftLogExportTask::ExportCommittedLogs(
                Vec::new(),
                Box::new(move |result| {
                    event_tx.send(PublishEvent::ExportFinished(result)).unwrap();
                }),
            ))
            .unwrap();

        // Completing the first segment must publish its staged data and main object
        // before the later export returns.
        put_permits.send(true).unwrap();
        initial_export_rx
            .recv_timeout(Duration::from_secs(5))
            .unwrap()
            .unwrap();
        match event_rx.recv_timeout(Duration::from_secs(5)).unwrap() {
            PublishEvent::PutStarted => {}
            PublishEvent::ExportFinished(result) => {
                panic!(
                    "export completed before publishing staged advances: {:?}",
                    result
                );
            }
        }
        assert!(matches!(
            event_rx.try_recv(),
            Err(std::sync::mpsc::TryRecvError::Empty)
        ));

        put_permits.send(true).unwrap();
        assert!(matches!(
            event_rx.recv_timeout(Duration::from_secs(5)).unwrap(),
            PublishEvent::PutStarted
        ));
        assert!(matches!(
            event_rx.try_recv(),
            Err(std::sync::mpsc::TryRecvError::Empty)
        ));

        put_permits.send(true).unwrap();
        match event_rx.recv_timeout(Duration::from_secs(5)).unwrap() {
            PublishEvent::ExportFinished(result) => result.unwrap(),
            PublishEvent::PutStarted => panic!("unexpected additional publication"),
        }
        let state = load_export_state(&engines.raft, advance.peer_id)
            .unwrap()
            .unwrap();
        assert_eq!(state.exported_index, next_index);
        worker.stop();
    }

    #[test]
    fn test_later_export_waits_through_active_publish_retry() {
        let (engines, _dir) = new_test_engines();
        let pd = Arc::new(TestPdClient::new(1, false));
        let (event_tx, event_rx) = std::sync::mpsc::channel();
        let (dfs, put_permits) = ControlledPutDfs::new(event_tx);
        let mut worker = tikv_util::worker::LazyWorker::new("test-export-publish-retry-worker");
        let scheduler = worker.scheduler();
        let runner = RaftLogExportRunner::new(
            engines.raft.clone(),
            engines.kv.clone(),
            Arc::new(dfs),
            pd,
            1,
            256 * 1024 * 1024,
            rfengine::CompressionType::Lz4Compression,
            None,
            scheduler.clone(),
            test_router(engines.raft.clone()),
        );
        assert!(worker.start_with_timer(runner));
        let mut advance = ExportAdvance {
            region_id: 1,
            peer_id: 1,
            commit_index: RAFT_INIT_LOG_INDEX,
        };

        scheduler
            .schedule_force(RaftLogExportTask::Advance(advance))
            .unwrap();
        let (initial_export_tx, initial_export_rx) = std::sync::mpsc::channel();
        scheduler
            .schedule_force(RaftLogExportTask::ExportCommittedLogs(
                Vec::new(),
                Box::new(move |result| {
                    initial_export_tx.send(result).unwrap();
                }),
            ))
            .unwrap();
        assert!(matches!(
            event_rx.recv_timeout(Duration::from_secs(5)).unwrap(),
            PublishEvent::PutStarted
        ));

        let next_index = RAFT_INIT_LOG_INDEX + 1;
        let mut entry = Entry::default();
        entry.index = next_index;
        entry.term = 1;
        entry.data = b"staged behind failed publication".to_vec().into();
        let mut wb = rfengine::WriteBatch::new();
        wb.append_raft_log(advance.peer_id, advance.region_id, 0, &entry);
        engines.raft.write(wb).unwrap();
        advance.commit_index = next_index;
        scheduler
            .schedule_force(RaftLogExportTask::Advance(advance))
            .unwrap();
        let (next_export_tx, next_export_rx) = std::sync::mpsc::channel();
        scheduler
            .schedule_force(RaftLogExportTask::ExportCommittedLogs(
                Vec::new(),
                Box::new(move |result| {
                    next_export_tx.send(result).unwrap();
                }),
            ))
            .unwrap();

        put_permits.send(false).unwrap();
        initial_export_rx
            .recv_timeout(Duration::from_secs(5))
            .unwrap()
            .unwrap_err();
        assert!(matches!(
            next_export_rx.try_recv(),
            Err(std::sync::mpsc::TryRecvError::Empty)
        ));

        assert!(matches!(
            event_rx.recv_timeout(Duration::from_secs(5)).unwrap(),
            PublishEvent::PutStarted
        ));
        put_permits.send(true).unwrap();
        assert!(matches!(
            event_rx.recv_timeout(Duration::from_secs(5)).unwrap(),
            PublishEvent::PutStarted
        ));
        assert!(matches!(
            next_export_rx.try_recv(),
            Err(std::sync::mpsc::TryRecvError::Empty)
        ));

        put_permits.send(true).unwrap();
        assert!(matches!(
            event_rx.recv_timeout(Duration::from_secs(5)).unwrap(),
            PublishEvent::PutStarted
        ));
        assert!(matches!(
            next_export_rx.try_recv(),
            Err(std::sync::mpsc::TryRecvError::Empty)
        ));

        put_permits.send(true).unwrap();
        next_export_rx
            .recv_timeout(Duration::from_secs(5))
            .unwrap()
            .unwrap();
        assert_eq!(
            load_export_state(&engines.raft, advance.peer_id)
                .unwrap()
                .unwrap()
                .exported_index,
            next_index
        );
        worker.stop();
    }

    #[test]
    fn test_advance_rotates_oversized_baseline_on_region_flush() {
        let (engines, _dir) = new_test_engines();
        let pd = Arc::new(TestPdClient::new(1, false));
        let dfs = Arc::new(InMemFs::new());
        let mut worker = tikv_util::worker::LazyWorker::new("test-baseline-replacement-worker");
        let scheduler = worker.scheduler();
        let runner = RaftLogExportRunner::new(
            engines.raft.clone(),
            engines.kv.clone(),
            dfs.clone(),
            pd,
            1,
            1,
            rfengine::CompressionType::Lz4Compression,
            Some(1),
            scheduler.clone(),
            test_router(engines.raft.clone()),
        );
        assert!(worker.start_with_timer(runner));

        let mut advance = ExportAdvance {
            region_id: 1,
            peer_id: 1,
            commit_index: RAFT_INIT_LOG_INDEX,
        };
        scheduler
            .schedule_force(RaftLogExportTask::Advance(advance))
            .unwrap();
        let initial_state = wait_export_state(&engines.raft, advance.peer_id, |state| {
            state.exported_index == RAFT_INIT_LOG_INDEX
        });
        assert_eq!(initial_state.exported_index, RAFT_INIT_LOG_INDEX);

        let next_index = RAFT_INIT_LOG_INDEX + 1;
        let mut entry = Entry::default();
        entry.index = next_index;
        entry.term = 1;
        entry.data = vec![7; 32].into();
        let mut shard_meta =
            load_engine_meta(&engines.raft, engines.raft.get_engine_id(), advance.peer_id).unwrap();
        shard_meta.seq = next_index;
        let mut wb = rfengine::WriteBatch::new();
        wb.append_raft_log(advance.peer_id, advance.region_id, 0, &entry);
        write_engine_meta(&mut wb, advance.peer_id, &shard_meta);
        engines.raft.write(wb).unwrap();

        advance.commit_index = next_index;
        scheduler
            .schedule_force(RaftLogExportTask::Advance(advance))
            .unwrap();
        let oversized_state = wait_export_state(&engines.raft, advance.peer_id, |state| {
            state.exported_index == next_index
        });
        assert!(oversized_state.estimated_entry_bytes_since_baseline > 1);

        let flush_index = next_index + 1;
        let mut change_set = kvengine::new_change_set(advance.region_id, shard_meta.ver);
        change_set.set_sequence(flush_index);
        change_set.mut_flush().set_version(flush_index);
        let mut custom_builder = rlog::CustomBuilder::new();
        custom_builder.set_change_set(&change_set);
        let mut request = kvproto::raft_cmdpb::RaftCmdRequest::default();
        request.set_custom_request(custom_builder.build());
        let mut flush_entry = Entry::default();
        flush_entry.index = flush_index;
        flush_entry.term = 1;
        flush_entry.context = ProposalContext::PRE_PROCESS.to_vec().into();
        flush_entry.data = request.write_to_bytes().unwrap().into();
        shard_meta.seq = flush_index;
        shard_meta.data_sequence = flush_index;
        let mut wb = rfengine::WriteBatch::new();
        wb.append_raft_log(advance.peer_id, advance.region_id, 0, &flush_entry);
        write_engine_meta(&mut wb, advance.peer_id, &shard_meta);
        engines.raft.write(wb).unwrap();
        advance.commit_index = flush_index;
        scheduler
            .schedule_force(RaftLogExportTask::Advance(advance))
            .unwrap();
        let replaced_state = wait_export_state(&engines.raft, advance.peer_id, |state| {
            state.exported_index == flush_index
        });
        assert_ne!(
            replaced_state.base_segment_id,
            oversized_state.base_segment_id
        );
        assert_eq!(replaced_state.exported_index, flush_index);
        assert_eq!(replaced_state.estimated_entry_bytes_since_baseline, 0);
        let key = dfs.file_key(replaced_state.base_segment_id, FileType::RaftLogSegment);
        let segment = decode_segment(&dfs.object(&key).unwrap()).unwrap();
        assert_eq!(segment.baselines.len(), 1);
        assert_eq!(segment.baselines[0].index, flush_index);
        assert!(segment.entries.is_empty());
        let entry_segment = load_entry_segment(&dfs, &segment, shard_meta.range.keyspace_id);
        assert!(entry_segment.baselines.is_empty());
        assert_eq!(entry_segment.entries.len(), 1);
        assert_eq!(entry_segment.entries[0].region_id, advance.region_id);
        assert_eq!(entry_segment.entries[0].index, flush_index);
        worker.stop();
    }

    #[test]
    fn test_failed_export_retries_staged_segment() {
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
            rfengine::CompressionType::Lz4Compression,
            None,
            scheduler.clone(),
            test_router(engines.raft.clone()),
        );
        assert!(worker.start_with_timer(runner));
        let advance = ExportAdvance {
            region_id: 1,
            peer_id: 1,
            commit_index: RAFT_INIT_LOG_INDEX,
        };
        scheduler
            .schedule_force(RaftLogExportTask::Advance(advance))
            .unwrap();
        pd.trigger_tso_failure();
        let (first_tx, first_rx) = std::sync::mpsc::channel();
        scheduler
            .schedule_force(RaftLogExportTask::ExportCommittedLogs(
                Vec::new(),
                Box::new(move |result| {
                    first_tx.send(result).unwrap();
                }),
            ))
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
            .schedule_force(RaftLogExportTask::ExportCommittedLogs(
                Vec::new(),
                Box::new(move |result| {
                    retry_tx.send(result).unwrap();
                }),
            ))
            .unwrap();
        retry_rx
            .recv_timeout(Duration::from_secs(5))
            .unwrap()
            .unwrap();
        let state = load_export_state(&engines.raft, advance.peer_id)
            .unwrap()
            .unwrap();
        assert_ne!(state.base_segment_id, 0);
        let key = dfs.file_key(state.base_segment_id, FileType::RaftLogSegment);
        assert!(dfs.object(&key).is_some());
        worker.stop();
    }
}
