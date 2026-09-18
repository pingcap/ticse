// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    borrow::Cow,
    cmp::Ordering,
    collections::{BTreeMap, BTreeSet, HashMap},
    convert::TryFrom,
    fmt::{Display, Formatter},
    io,
    ops::Range,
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
    RaftEntrySegmentDataFile, RaftEntrySegmentRegionBlock, RaftLogBaseline, RegionExportState,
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
        CasualMessage, CommittedLogBackupResults, PeerTag, ProposalContext, RegionIdVer,
        export_control::ExportControl,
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
    ExportCommittedLogs(
        Vec<ExportAdvance>,
        Callback<Result<CommittedLogBackupResults>>,
    ),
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

#[derive(Debug)]
struct EncodedSegmentDataFile {
    data: Bytes,
    region_blocks: Vec<RaftEntrySegmentRegionBlock>,
}

fn compress_segment_block(
    data: Bytes,
    compression_type: rfengine::CompressionType,
) -> Result<Bytes> {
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

fn validate_segment_records(records: &[RaftEntryRecord]) -> Result<()> {
    if records.is_empty() {
        return Err(box_err!("raft entry segment data file has no entries"));
    }
    if records
        .iter()
        .any(|record| record.region_id == 0 || record.index == 0)
    {
        return Err(box_err!(
            "raft entry segment data file has an invalid region or index"
        ));
    }
    for records in records.windows(2) {
        let previous = &records[0];
        let current = &records[1];
        if previous.region_id > current.region_id {
            return Err(box_err!(
                "raft entry segment records are not ordered by region ID"
            ));
        }
        if previous.region_id == current.region_id && previous.index >= current.index {
            return Err(box_err!(
                "raft entry segment records for region {} are not ordered by index",
                current.region_id
            ));
        }
    }
    Ok(())
}

fn encode_segment_data_file(
    segment: &mut RaftEntrySegment,
    compression_type: rfengine::CompressionType,
) -> Result<EncodedSegmentDataFile> {
    let records = std::mem::take(&mut segment.entries).into_vec();
    let result = encode_segment_region_blocks(
        segment.version,
        segment.segment_id,
        segment.cluster_id,
        records,
        compression_type,
    );
    segment.entries = result.1.into();
    result.0
}

fn encode_segment_region_blocks(
    version: u32,
    segment_id: u64,
    cluster_id: u64,
    records: Vec<RaftEntryRecord>,
    compression_type: rfengine::CompressionType,
) -> (Result<EncodedSegmentDataFile>, Vec<RaftEntryRecord>) {
    if let Err(err) = validate_segment_records(&records) {
        return (Err(err), records);
    }

    let mut remaining = records.into_iter().peekable();
    let mut restored = Vec::with_capacity(remaining.size_hint().0);
    let mut data = Vec::new();
    let mut region_blocks = Vec::new();
    while let Some(first) = remaining.next() {
        let region_id = first.region_id;
        let mut region_records = vec![first];
        while remaining
            .peek()
            .is_some_and(|record| record.region_id == region_id)
        {
            region_records.push(remaining.next().unwrap());
        }

        let first_index = region_records.first().unwrap().index;
        let last_index = region_records.last().unwrap().index;
        let mut block_segment = RaftEntrySegment::new();
        block_segment.version = version;
        block_segment.segment_id = segment_id;
        block_segment.cluster_id = cluster_id;
        block_segment.entries = region_records.into();
        let encoded = encode_segment(&mut block_segment);
        restored.extend(std::mem::take(&mut block_segment.entries).into_vec());
        let encoded = match encoded {
            Ok(encoded) => encoded,
            Err(err) => {
                restored.extend(remaining);
                return (Err(err), restored);
            }
        };
        let uncompressed_length = encoded.len() as u64;
        let compressed = match compress_segment_block(encoded, compression_type) {
            Ok(compressed) => compressed,
            Err(err) => {
                restored.extend(remaining);
                return (Err(err), restored);
            }
        };

        let mut region_block = RaftEntrySegmentRegionBlock::new();
        region_block.region_id = region_id;
        region_block.first_index = first_index;
        region_block.last_index = last_index;
        region_block.compressed_offset = data.len() as u64;
        region_block.compressed_length = compressed.len() as u64;
        region_block.uncompressed_length = uncompressed_length;
        data.extend_from_slice(&compressed);
        region_blocks.push(region_block);
    }

    (
        Ok(EncodedSegmentDataFile {
            data: data.into(),
            region_blocks,
        }),
        restored,
    )
}

fn validate_data_file(file: &RaftEntrySegmentDataFile) -> Result<u64> {
    if file.id == 0 {
        return Err(box_err!("raft entry segment data file has no ID"));
    }
    if file.compression_type != rfengine::CompressionType::NoCompression.to()
        && file.compression_type != rfengine::CompressionType::Lz4Compression.to()
    {
        return Err(box_err!(
            "unsupported raft entry segment compression type {}",
            file.compression_type
        ));
    }
    if file.region_blocks.is_empty() {
        return Err(box_err!(
            "raft entry segment data file {} has no region blocks",
            file.id
        ));
    }

    let mut expected_offset = 0;
    let mut previous_region_id = None;
    for block in &file.region_blocks {
        if block.region_id == 0 {
            return Err(box_err!(
                "raft entry segment data file {} has an invalid region ID",
                file.id
            ));
        }
        if previous_region_id.is_some_and(|previous| previous >= block.region_id) {
            return Err(box_err!(
                "raft entry segment data file {} region blocks are not ordered",
                file.id
            ));
        }
        if block.first_index == 0 || block.first_index > block.last_index {
            return Err(box_err!(
                "raft entry segment data file {} has invalid index bounds for region {}",
                file.id,
                block.region_id
            ));
        }
        if block.compressed_offset != expected_offset
            || block.compressed_length == 0
            || block.uncompressed_length == 0
        {
            return Err(box_err!(
                "raft entry segment data file {} has invalid block offsets for region {}",
                file.id,
                block.region_id
            ));
        }
        expected_offset = expected_offset
            .checked_add(block.compressed_length)
            .ok_or_else(|| -> crate::Error {
                box_err!("raft entry segment data file {} is too large", file.id)
            })?;
        previous_region_id = Some(block.region_id);
    }
    Ok(expected_offset)
}

/// Selects the single byte range containing every requested Region in a data
/// file.
///
/// Blocks between the first and last requested Region are deliberately
/// included, so each data file needs at most one object-store range request.
pub fn segment_data_file_range(
    file: &RaftEntrySegmentDataFile,
    region_ids: &BTreeSet<u64>,
) -> Result<Option<Range<u64>>> {
    validate_data_file(file)?;
    let mut selected = file
        .region_blocks
        .iter()
        .filter(|block| region_ids.contains(&block.region_id));
    let Some(first) = selected.next() else {
        return Ok(None);
    };
    let last = selected.last().unwrap_or(first);
    let end = last
        .compressed_offset
        .checked_add(last.compressed_length)
        .ok_or_else(|| -> crate::Error {
            box_err!("raft entry segment data file {} is too large", file.id)
        })?;
    Ok(Some(first.compressed_offset..end))
}

fn decompress_segment_block(data: &[u8], compression_type: u32) -> Result<Cow<'_, [u8]>> {
    if compression_type == rfengine::CompressionType::NoCompression.to() {
        return Ok(Cow::Borrowed(data));
    }
    let decompressed =
        rfengine::decompress_lz4(data).map_err(|err| -> crate::Error { box_err!(err) })?;
    Ok(Cow::Owned(decompressed))
}

/// Decodes and validates requested Region blocks from an indexed byte range.
/// Blocks carried only because they fall inside the range envelope are not
/// decompressed.
pub fn decode_segment_data_file(
    data: &[u8],
    file: &RaftEntrySegmentDataFile,
    range_start: u64,
    region_ids: &BTreeSet<u64>,
) -> Result<RaftEntrySegment> {
    let file_length = validate_data_file(file)?;
    let range_length = data.len() as u64;
    let range_end = range_start
        .checked_add(range_length)
        .ok_or_else(|| -> crate::Error {
            box_err!(
                "raft entry segment data file {} range is too large",
                file.id
            )
        })?;
    if range_start >= file_length || range_end > file_length {
        return Err(box_err!(
            "raft entry segment data file {} range is out of bounds",
            file.id
        ));
    }

    let Some(first_block) = file
        .region_blocks
        .iter()
        .position(|block| block.compressed_offset == range_start)
    else {
        return Err(box_err!(
            "raft entry segment data file {} range does not start on a block boundary",
            file.id
        ));
    };
    let selected_blocks = file
        .region_blocks
        .iter()
        .skip(first_block)
        .take_while(|block| block.compressed_offset < range_end);
    let mut decoded = RaftEntrySegment::new();
    decoded.version = RAFT_ENTRY_SEGMENT_VERSION;
    decoded.segment_id = file.id;
    let mut decoded_end = range_start;
    for block in selected_blocks {
        let block_end = block.compressed_offset + block.compressed_length;
        if block_end > range_end {
            return Err(box_err!(
                "raft entry segment data file {} range ends inside region {}",
                file.id,
                block.region_id
            ));
        }
        decoded_end = block_end;
        if !region_ids.contains(&block.region_id) {
            continue;
        }
        let relative_start = (block.compressed_offset - range_start) as usize;
        let relative_end = (block_end - range_start) as usize;
        let uncompressed =
            decompress_segment_block(&data[relative_start..relative_end], file.compression_type)?;
        if uncompressed.len() as u64 != block.uncompressed_length {
            return Err(box_err!(
                "raft entry segment data file {} uncompressed length mismatch for region {}",
                file.id,
                block.region_id
            ));
        }
        let mut block_segment = decode_segment(&uncompressed)?;
        validate_segment_records(&block_segment.entries)?;
        if block_segment.segment_id != file.id
            || !block_segment.segment_data.is_empty()
            || block_segment.entries.is_empty()
            || block_segment
                .entries
                .iter()
                .any(|record| record.region_id != block.region_id)
            || block_segment.entries.first().unwrap().index != block.first_index
            || block_segment.entries.last().unwrap().index != block.last_index
        {
            return Err(box_err!(
                "raft entry segment data file {} contents mismatch for region {}",
                file.id,
                block.region_id
            ));
        }
        if decoded.entries.is_empty() {
            decoded.cluster_id = block_segment.cluster_id;
        } else if decoded.cluster_id != block_segment.cluster_id {
            return Err(box_err!(
                "raft entry segment data file {} has inconsistent cluster IDs",
                file.id
            ));
        }
        append_repeated(
            &mut decoded.entries,
            std::mem::take(&mut block_segment.entries).into_vec(),
        );
    }
    if decoded_end != range_end {
        return Err(box_err!(
            "raft entry segment data file {} range does not end on a block boundary",
            file.id
        ));
    }
    if decoded.entries.is_empty() {
        return Err(box_err!(
            "raft entry segment data file {} range has no requested regions",
            file.id
        ));
    }
    Ok(decoded)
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
    let (_, change_set) = decode_snap_data(&snapshot_data)?;
    let mut baseline = RaftLogBaseline::new();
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
pub(super) struct EntryExportMetadata {
    pub(super) dependencies: Vec<FileDependency>,
}

// Ingest is encoded as an engine-meta ChangeSet. Replaying its ingest_files
// opens the referenced SST/blob objects, while replaying a txn-file command
// opens its chunks. Flush and compaction also use engine-meta ChangeSets, but
// their files are physical outputs rather than entry dependencies.
pub(super) fn entry_export_metadata(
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
    let dependencies = if custom.is_txn_file_ref() {
        custom
            .get_txn_file_ref()?
            .take_chunk_ids()
            .into_iter()
            .map(|id| dependency(FileType::TxnChunk, id))
            .collect()
    } else if rlog::is_engine_meta_log(custom.get_raw()) {
        let change_set = custom.get_change_set()?;
        if change_set.has_ingest_files() {
            dependencies_from_ingest_files(change_set.get_ingest_files())
        } else {
            BTreeSet::new()
        }
    } else {
        BTreeSet::new()
    };
    Ok(EntryExportMetadata {
        dependencies: to_dependencies(dependencies),
    })
}

pub(crate) fn load_export_state(
    raft: &rfengine::RfEngine,
    peer_id: u64,
) -> Result<Option<RegionExportState>> {
    let Some(data) = raft.get_state(peer_id, RAFT_LOG_EXPORT_STATE_KEY) else {
        return Ok(None);
    };
    if data.is_empty() {
        return Ok(None);
    }
    let mut state = RegionExportState::new();
    state.merge_from_bytes(&data)?;
    Ok(Some(state))
}

/// Loads a usable export state covering at least `min_index`.
pub fn load_ready_export_state(
    raft: &rfengine::RfEngine,
    peer_id: u64,
    min_index: u64,
) -> Option<RegionExportState> {
    let control = ExportControl::load(raft, peer_id);
    load_export_state(raft, peer_id)
        .ok()
        .flatten()
        .filter(|state| control.accepts(state) && export_state_is_ready(state, min_index))
}

pub(crate) type RaftLogExportScheduler = Scheduler<RaftLogExportTask>;

#[derive(Clone)]
struct ExportRegion {
    id: u64,
    epoch_version: u64,
    start_key: Vec<u8>,
    end_key: Vec<u8>,
}

impl ExportRegion {
    fn new(region: &kvproto::metapb::Region) -> Self {
        Self {
            id: region.id,
            epoch_version: region.get_region_epoch().version,
            start_key: region.start_key.clone(),
            end_key: region.end_key.clone(),
        }
    }

    fn matches(&self, region: &kvproto::metapb::Region) -> bool {
        self.id == region.id
            && self.epoch_version == region.get_region_epoch().version
            && self.start_key == region.start_key
            && self.end_key == region.end_key
    }
}

#[derive(Clone)]
struct RegionExportProgress {
    region: ExportRegion,
    peer_id: u64,
    // This is the input state. Pending entries are represented by the fields below.
    base_state: RegionExportState,
    exported_index: u64,
    dependencies: BTreeSet<(u32, u64)>,
    has_staged_entries: bool,
}

impl RegionExportProgress {
    fn load(
        raft: &rfengine::RfEngine,
        peer_id: u64,
        region: &kvproto::metapb::Region,
        truncated_index: u64,
        generation: u64,
    ) -> Result<Self> {
        let loaded =
            load_export_state(raft, peer_id)?.filter(|state| state.generation == generation);
        let mut state = match loaded {
            Some(state)
                if export_state_is_valid(&state)
                    && (!state.has_baseline() || baseline_restores_region(&state, region)) =>
            {
                state
            }
            _ => invalid_state(truncated_index),
        };
        state.generation = generation;
        let exported_index = state.exported_index;
        Ok(Self {
            region: ExportRegion::new(region),
            peer_id,
            base_state: state,
            exported_index,
            dependencies: BTreeSet::new(),
            has_staged_entries: false,
        })
    }

    fn matches(
        &self,
        peer_id: u64,
        region: &kvproto::metapb::Region,
        truncated_index: u64,
    ) -> bool {
        self.region.matches(region)
            && self.peer_id == peer_id
            && self.exported_index >= truncated_index
    }

    fn has_baseline(&self) -> bool {
        self.base_state.has_baseline()
    }

    fn stage_baseline(&mut self, baseline: RaftLogBaseline) {
        let generation = self.base_state.generation;
        self.base_state = invalid_state(baseline.index);
        self.base_state.generation = generation;
        self.base_state.set_baseline(baseline);
        self.exported_index = self.base_state.exported_index;
        self.dependencies.clear();
        self.has_staged_entries = false;
    }

    fn stage_entries(
        &mut self,
        exported_index: u64,
        dependencies: Vec<FileDependency>,
        has_entries: bool,
    ) {
        self.exported_index = exported_index;
        self.has_staged_entries |= has_entries;
        self.dependencies.extend(
            dependencies
                .into_iter()
                .map(|dependency| (dependency.file_type, dependency.file_id)),
        );
    }

    fn export_state(&self, segment_id: u64) -> RegionExportState {
        let mut state = self.base_state.clone();
        state.exported_index = self.exported_index;
        let mut dependencies = state
            .dependency_objects
            .iter()
            .map(|dependency| (dependency.file_type, dependency.file_id))
            .collect::<BTreeSet<_>>();
        dependencies.extend(&self.dependencies);
        state.dependency_objects = to_dependencies(dependencies).into();
        if segment_id != 0 {
            if state.base_segment_id == 0 {
                state.base_segment_id = segment_id;
            }
            state.end_segment_id = segment_id;
        }
        state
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
    entries: Vec<RaftEntryRecord>,
    estimated_size: usize,
}

impl BufferedRegion {
    fn new(progress: RegionExportProgress, keyspace_id: u32) -> Self {
        Self {
            progress,
            keyspace_id,
            entries: Vec::new(),
            estimated_size: 0,
        }
    }
}

struct FetchedEntries {
    records: Vec<RaftEntryRecord>,
    dependencies: Vec<FileDependency>,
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
        self.regions.is_empty()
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
        generation: u64,
    ) -> Result<()> {
        if let Some(buffered) = self.regions.get(&advance.region_id) {
            if buffered.keyspace_id == keyspace_id
                && buffered.progress.base_state.generation == generation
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
                    "exported_index" => progress.exported_index,
                    "truncated_index" => truncated_index);
                self.remove_region(advance.region_id);
            }
        }
        let progress =
            RegionExportProgress::load(raft, advance.peer_id, region, truncated_index, generation)?;
        self.regions.insert(
            advance.region_id,
            BufferedRegion::new(progress, keyspace_id),
        );
        Ok(())
    }

    fn stage_baseline(&mut self, region: &kvproto::metapb::Region, baseline: RaftLogBaseline) {
        let buffered = self.regions.get_mut(&region.id).unwrap();
        buffered.progress.stage_baseline(baseline);
    }

    fn stage_entries(
        &mut self,
        region_id: u64,
        records: Vec<RaftEntryRecord>,
        exported_index: u64,
        dependencies: Vec<FileDependency>,
    ) {
        let has_entries = !records.is_empty();
        let estimated_size = records.iter().fold(0usize, |size, record| {
            size.saturating_add(record.compute_size() as usize)
        });
        let buffered = self.regions.get_mut(&region_id).unwrap();
        if buffered.entries.is_empty() {
            buffered.entries = records;
        } else {
            buffered.entries.extend(records);
        }
        buffered
            .progress
            .stage_entries(exported_index, dependencies, has_entries);
        buffered.estimated_size = buffered.estimated_size.saturating_add(estimated_size);
        self.estimated_size = self.estimated_size.saturating_add(estimated_size);
    }

    fn advance(
        &mut self,
        advance: ExportAdvance,
        fetch: impl FnOnce(u64, u64) -> Result<FetchedEntries>,
    ) -> Result<()> {
        let previous_exported_index = self.regions[&advance.region_id].progress.exported_index;

        if previous_exported_index < advance.commit_index {
            let low = previous_exported_index + 1;
            let high = advance.commit_index + 1;
            let fetched = fetch(low, high)?;
            self.stage_entries(
                advance.region_id,
                fetched.records,
                advance.commit_index,
                fetched.dependencies,
            );
        }
        Ok(())
    }

    fn remove_region(&mut self, region_id: u64) {
        let Some(buffered) = self.regions.remove(&region_id) else {
            return;
        };
        self.estimated_size -= buffered.estimated_size;
    }

    fn freeze(&mut self) -> StagedSegmentState {
        let cluster_id = self.cluster_id;
        let new_segment = || {
            let mut segment = RaftEntrySegment::new();
            segment.version = RAFT_ENTRY_SEGMENT_VERSION;
            segment.cluster_id = cluster_id;
            segment
        };
        let segment = new_segment();
        let mut entry_segments = BTreeMap::new();
        let mut states = HashMap::new();
        let mut regions = std::mem::take(&mut self.regions)
            .into_iter()
            .collect::<Vec<_>>();
        regions.sort_unstable_by_key(|(region_id, _)| *region_id);
        for (region_id, buffered) in regions {
            if !buffered.entries.is_empty() {
                let entry_segment = entry_segments
                    .entry(buffered.keyspace_id)
                    .or_insert_with(&new_segment);
                append_repeated(&mut entry_segment.entries, buffered.entries);
            }
            states.insert(region_id, buffered.progress);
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

/// One Region's flushed state and the identity captured for its publication.
pub(crate) struct CompletedRegionExport {
    region: ExportRegion,
    peer_id: u64,
    state: RegionExportState,
}

impl CompletedRegionExport {
    fn backup_state(&self) -> rfenginepb::RegionExport {
        let mut export = rfenginepb::RegionExport::new();
        export.region_id = self.region.id;
        export.epoch_version = self.region.epoch_version;
        export.start_key = self.region.start_key.clone();
        export.end_key = self.region.end_key.clone();
        export.set_state(self.state.clone());
        export
    }
}

impl StagedSegmentState {
    fn complete_states(&self, segment_id: u64) -> Vec<CompletedRegionExport> {
        let mut completed = Vec::with_capacity(self.states.len());
        for staged in self.states.values() {
            completed.push(CompletedRegionExport {
                region: staged.region.clone(),
                peer_id: staged.peer_id,
                state: staged.export_state(if staged.has_staged_entries {
                    segment_id
                } else {
                    0
                }),
            });
        }
        completed
    }
}

/// Returns whether the baseline snapshot can initialize the requested Region.
/// This is a backup/export eligibility check, not part of the CvRDT join.
pub(crate) fn baseline_restores_region(
    state: &RegionExportState,
    region: &kvproto::metapb::Region,
) -> bool {
    let Some(baseline) = state.baseline.as_ref() else {
        return false;
    };
    let Ok((baseline_region, _)) = decode_snap_data(&baseline.snapshot_data) else {
        return false;
    };
    baseline_region.id == region.id
        && baseline_region.get_region_epoch().version == region.get_region_epoch().version
        && baseline_region.start_key == region.start_key
        && baseline_region.end_key == region.end_key
}

fn export_state_body_cmp(left: &RegionExportState, right: &RegionExportState) -> Result<Ordering> {
    let progress_ordering = left
        .exported_index
        .cmp(&right.exported_index)
        .then_with(|| {
            let left_baseline_index = left
                .baseline
                .as_ref()
                .map_or(left.exported_index, |baseline| baseline.index);
            let right_baseline_index = right
                .baseline
                .as_ref()
                .map_or(right.exported_index, |baseline| baseline.index);
            left_baseline_index.cmp(&right_baseline_index)
        })
        .then_with(|| left.has_baseline().cmp(&right.has_baseline()));
    if progress_ordering != Ordering::Equal {
        return Ok(progress_ordering);
    }

    // The remaining correctness-bearing fields are determined by the progress
    // pair. Keep a deterministic fallback for equivalent artifacts so replicas
    // still converge if they receive independently encoded states.
    let mut left = left.clone();
    let mut right = right.clone();
    left.end_segment_id = 0;
    right.end_segment_id = 0;
    Ok(left.write_to_bytes()?.cmp(&right.write_to_bytes()?))
}

/// Joins two replicas of the same Raft group's committed-log export state.
///
/// A farther exported prefix wins. At the same prefix, a baseline-free state
/// invalidates older baselines, while a baseline at that prefix supersedes the
/// invalidation.
/// `end_segment_id` is only an upper-bound filter and therefore grows
/// independently of the selected state body.
pub(crate) fn join_export_states(
    left: &RegionExportState,
    right: &RegionExportState,
) -> Result<RegionExportState> {
    if left.generation != right.generation {
        return Err(box_err!(
            "cannot join export progress from different lifecycles"
        ));
    }
    let mut joined = match export_state_body_cmp(left, right)? {
        Ordering::Less => right.clone(),
        Ordering::Equal | Ordering::Greater => left.clone(),
    };
    joined.end_segment_id = left.end_segment_id.max(right.end_segment_id);
    Ok(joined)
}

/// Returns whether an export state is structurally valid CvRDT state.
pub(crate) fn export_state_is_valid(state: &RegionExportState) -> bool {
    if !state.has_baseline() {
        return true;
    }
    let baseline = state.get_baseline();
    let segment_range_is_valid = if state.exported_index == baseline.index {
        true
    } else {
        state.base_segment_id != 0 && state.end_segment_id >= state.base_segment_id
    };
    baseline.index <= state.exported_index && segment_range_is_valid
}

/// Returns whether a state can fence Raft-log GC or serve a backup through
/// `min_index`.
pub(crate) fn export_state_is_ready(state: &RegionExportState, min_index: u64) -> bool {
    state.has_baseline() && export_state_is_valid(state) && state.exported_index >= min_index
}

pub(crate) fn write_export_state(
    wb: &mut rfengine::WriteBatch,
    peer_id: u64,
    region: &kvproto::metapb::Region,
    state: &RegionExportState,
) -> Result<()> {
    let keyspace_id = ApiV2::get_u32_keyspace_id_by_key(&region.start_key).unwrap_or_default();
    wb.set_state(
        peer_id,
        region.id,
        keyspace_id,
        RAFT_LOG_EXPORT_STATE_KEY,
        &state.write_to_bytes()?,
    );
    Ok(())
}

pub(crate) fn apply_export_state(
    raft: &rfengine::RfEngine,
    peer_id: u64,
    region: &kvproto::metapb::Region,
    state: &RegionExportState,
) -> Result<()> {
    let mut wb = rfengine::WriteBatch::new();
    write_export_state(&mut wb, peer_id, region, state)?;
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
        let mut decryption_buf = Vec::new();
        let mut records = Vec::with_capacity(entries.len());
        for entry in &entries {
            let metadata =
                entry_export_metadata(tag, entry, &mut encryption_state, &mut decryption_buf)?;
            for dependency in metadata.dependencies {
                let dependency = (dependency.file_type, dependency.file_id);
                dependencies.insert(dependency);
            }
            records.push(record_entry(region.id, entry));
        }
        Ok(FetchedEntries {
            records,
            dependencies: to_dependencies(dependencies),
        })
    }
}

pub(crate) enum PublishOutcome {
    Published(Vec<CompletedRegionExport>),
    Failed {
        staged_segment: StagedSegmentState,
        error: crate::Error,
    },
}

/// Requests snapshots of (Region ID, peer ID) at the publication boundary.
struct PublishRequest {
    regions: Vec<(u64, u64)>,
    callback: Callback<Result<CommittedLogBackupResults>>,
}

struct PublishLifecycle {
    callbacks: Vec<PublishRequest>,
    // These requests must wait for the next buffer to be published.
    next_export_callbacks: Vec<PublishRequest>,
    retry: Option<StagedSegmentState>,
}

/// Returns only the requested Regions from this publication's snapshot.
fn finish_publish(
    raft: &rfengine::RfEngine,
    callbacks: impl IntoIterator<Item = PublishRequest>,
    result: std::result::Result<&[CompletedRegionExport], &str>,
) {
    let mut callbacks = callbacks.into_iter().peekable();
    if callbacks.peek().is_none() {
        return;
    }
    let mut snapshot = result.map(|states| {
        states
            .iter()
            .map(|state| (state.region.id, state.backup_state()))
            .collect::<HashMap<_, _>>()
    });
    for PublishRequest { regions, callback } in callbacks {
        let states = regions
            .into_iter()
            .map(|(region_id, peer_id)| {
                let result = match &mut snapshot {
                    Err(error) => Err(crate::Error::ExportNotReady {
                        region_id,
                        peer_id,
                        message: format!("publish failed: {error}"),
                    }),
                    Ok(snapshot) => match snapshot.entry(region_id) {
                        std::collections::hash_map::Entry::Occupied(entry) => {
                            Ok(entry.get().clone())
                        }
                        std::collections::hash_map::Entry::Vacant(entry) => {
                            load_previous_export(raft, region_id, peer_id)
                                .map(|state| entry.insert(state).clone())
                        }
                    },
                };
                (region_id, result)
            })
            .collect();
        callback(Ok(states));
    }
}

/// RfEngine holds installed, joined export progress, never the entries staged
/// for the next publication. Its baseline also supplies the matching identity.
fn load_previous_export(
    raft: &rfengine::RfEngine,
    region_id: u64,
    peer_id: u64,
) -> Result<rfenginepb::RegionExport> {
    let state = load_export_state(raft, peer_id)?
        .filter(|state| export_state_is_ready(state, 0))
        .ok_or_else(|| crate::Error::ExportNotReady {
            region_id,
            peer_id,
            message: "no previously published baseline".to_owned(),
        })?;
    let (region, _) = decode_snap_data(&state.get_baseline().snapshot_data)?;
    if region.id != region_id {
        return Err(crate::Error::RegionNotFound(region_id, None));
    }
    Ok(CompletedRegionExport {
        region: ExportRegion::new(&region),
        peer_id,
        state,
    }
    .backup_state())
}

pub(crate) struct RaftLogExportRunner {
    resources: RaftLogExportResources,
    scheduler: RaftLogExportScheduler,
    segment_target_size: usize,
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
        let progress = &self
            .progress_buffer
            .regions
            .get(&region.id)
            .unwrap()
            .progress;
        self.broadcast_baseline(region.id, progress.peer_id, progress.export_state(0));
        Ok(())
    }

    fn broadcast_baseline(&self, region_id: u64, peer_id: u64, state: RegionExportState) {
        NATIVE_BR_RAFT_LOG_EXPORT_BASELINE_COUNTER.inc();
        self.router.send_casual_msg(
            region_id,
            CasualMessage::RaftLogExportState {
                peer_id,
                state,
                callback: Box::new(|_| {}),
            },
        );
    }

    fn advance_region(
        &mut self,
        advance: ExportAdvance,
        region: &kvproto::metapb::Region,
        shard_meta: &ShardMeta,
    ) -> Result<()> {
        let resources = &self.resources;
        self.progress_buffer.advance(advance, |low, high| {
            resources.fetch_entries(advance.peer_id, region, shard_meta, low, high)
        })
    }

    /// Prepares one advance, retaining staged work but returning preparation
    /// errors.
    fn prepare_export(&mut self, advance: ExportAdvance) -> Result<()> {
        #[allow(clippy::result_large_err)]
        let result: Result<()> = (|| {
            let truncated_index = self
                .resources
                .raft
                .get_truncated_index(advance.peer_id)
                .unwrap_or_default();
            let shard_meta = load_export_shard_meta(&self.resources.raft, advance)?;
            let region = region_from_shard_meta(&shard_meta);
            let control = ExportControl::from_meta(&shard_meta);
            if !control.is_running() {
                self.progress_buffer.remove_region(advance.region_id);
                return Err(crate::Error::ExportNotReady {
                    region_id: advance.region_id,
                    peer_id: advance.peer_id,
                    message: "export is stopped".to_owned(),
                });
            }
            self.progress_buffer.load(
                &self.resources.raft,
                advance,
                &region,
                shard_meta.range.keyspace_id,
                truncated_index,
                control.generation,
            )?;
            let progress = &self
                .progress_buffer
                .regions
                .get(&advance.region_id)
                .unwrap()
                .progress;
            let has_baseline = progress.has_baseline();
            let buffered = self
                .progress_buffer
                .regions
                .get(&advance.region_id)
                .unwrap();
            let already_exported =
                has_baseline && buffered.progress.exported_index >= advance.commit_index;
            if already_exported {
                if buffered.estimated_size == 0 {
                    self.progress_buffer.remove_region(advance.region_id);
                }
                return Ok(());
            }
            if !has_baseline {
                self.create_baseline(&region, &shard_meta)?;
            }
            self.advance_region(advance, &region, &shard_meta)?;
            Ok(())
        })();

        let Err(err) = result else {
            return Ok(());
        };
        if self
            .progress_buffer
            .regions
            .get(&advance.region_id)
            .is_some_and(|buffered| buffered.entries.is_empty())
        {
            self.progress_buffer.remove_region(advance.region_id);
        }
        error!("raft log export prepare failed";
            "region_id" => advance.region_id,
            "peer_id" => advance.peer_id,
            "target_index" => advance.commit_index,
            "err" => ?err);
        Err(err)
    }

    fn start_publish(&mut self, callbacks: Vec<PublishRequest>) {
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
        let states = match outcome {
            PublishOutcome::Published(states) => states,
            PublishOutcome::Failed {
                staged_segment,
                error,
            } => {
                let error_message = error.to_string();
                error!("raft log export publish job failed"; "err" => %error_message);
                let callbacks = std::mem::take(&mut publish.callbacks);
                publish.retry = Some(staged_segment);
                self.publish = Some(publish);
                finish_publish(&self.resources.raft, callbacks, Err(&error_message));
                return;
            }
        };
        if self.progress_buffer.is_empty() {
            publish.callbacks.append(&mut publish.next_export_callbacks);
        }
        finish_publish(&self.resources.raft, publish.callbacks, Ok(&states));

        let next_export_callbacks = publish.next_export_callbacks;
        if next_export_callbacks.is_empty() {
            if self.progress_buffer.is_full(self.segment_target_size) {
                self.start_publish(Vec::new());
            }
            return;
        }
        self.start_publish(next_export_callbacks);
    }

    fn advance_export(&mut self, advance: ExportAdvance) {
        let _ = self.prepare_export(advance);
        if self.publish.is_none() && self.progress_buffer.is_full(self.segment_target_size) {
            self.start_publish(Vec::new());
        }
    }

    fn export_committed_logs(
        &mut self,
        advances: Vec<ExportAdvance>,
        callback: Callback<Result<CommittedLogBackupResults>>,
    ) {
        for &advance in &advances {
            if let Err(err) = self.prepare_export(advance) {
                callback(Ok(vec![(advance.region_id, Err(err))]));
                return;
            }
        }
        let callback = PublishRequest {
            regions: advances
                .into_iter()
                .map(|a| (a.region_id, a.peer_id))
                .collect(),
            callback,
        };
        if let Some(publish) = &mut self.publish {
            if self.progress_buffer.is_empty() {
                publish.callbacks.push(callback);
            } else {
                publish.next_export_callbacks.push(callback);
            }
        } else if self.progress_buffer.is_empty() {
            finish_publish(&self.resources.raft, [callback], Ok(&[]));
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
            finish_publish(
                &self.resources.raft,
                publish
                    .callbacks
                    .into_iter()
                    .chain(publish.next_export_callbacks),
                Err("raft log export worker stopped"),
            );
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

fn invalid_state(truncated_index: u64) -> RegionExportState {
    let mut state = RegionExportState::new();
    state.exported_index = truncated_index;
    state
}

fn load_export_shard_meta(raft: &rfengine::RfEngine, advance: ExportAdvance) -> Result<ShardMeta> {
    let Some(shard_meta) = load_engine_meta(raft, raft.get_engine_id(), advance.peer_id) else {
        return Err(crate::Error::ExportNotReady {
            region_id: advance.region_id,
            peer_id: advance.peer_id,
            message: "raft log export shard metadata is missing".to_owned(),
        });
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
        return Err(crate::Error::ExportNotReady {
            region_id: advance.region_id,
            peer_id: advance.peer_id,
            message: format!(
                "raft log export shard metadata is not ready: {reason}, meta seq {}, data sequence {}, captured commit index {}",
                shard_meta.seq, shard_meta.data_sequence, advance.commit_index
            ),
        });
    }
    Ok(shard_meta)
}

async fn install_published_states(
    router: RaftRouter,
    completed: Vec<CompletedRegionExport>,
) -> PublishOutcome {
    let mut pending = Vec::with_capacity(completed.len());
    for progress in completed {
        let (tx, rx) = tokio::sync::oneshot::channel();
        router.send_casual_msg(
            progress.region.id,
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

    let mut states = Vec::with_capacity(pending.len());
    for (progress, result) in pending {
        // State installation may lose a join with newer peer state. The objects
        // in this publication still describe this captured, restorable snapshot.
        let _ = result.await;
        states.push(progress);
    }
    PublishOutcome::Published(states)
}

async fn publish_staged_segment(
    resources: RaftLogExportResources,
    mut staged_segment: StagedSegmentState,
) -> std::result::Result<Vec<CompletedRegionExport>, (StagedSegmentState, crate::Error)> {
    let result = async {
        if staged_segment.entry_segments.is_empty() {
            return Ok(staged_segment.complete_states(0));
        }
        assign_segment_ids(resources.pd.as_ref(), &mut staged_segment).await?;
        let segment_id = staged_segment.segment.segment_id;
        staged_segment.segment.segment_data.clear();
        for (keyspace_id, entry_segment) in &mut staged_segment.entry_segments {
            let compression_type = resources.compression_type;
            let encoded = encode_segment_data_file(entry_segment, compression_type)?;
            let data_file_id = entry_segment.segment_id;
            publish_object(
                &resources,
                data_file_id,
                FileType::RaftLogSegmentData,
                encoded.data,
            )
            .await?;
            let mut data_file = RaftEntrySegmentDataFile::new();
            data_file.id = data_file_id;
            data_file.compression_type = compression_type.to();
            data_file.region_blocks = encoded.region_blocks.into();
            let mut segment_data = RaftEntrySegmentData::new();
            segment_data.keyspace_id = *keyspace_id;
            segment_data.data_files.push(data_file);
            staged_segment.segment.segment_data.push(segment_data);
        }
        publish_segment_object(
            &resources,
            &mut staged_segment.segment,
            FileType::RaftLogSegment,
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
) -> Result<u64> {
    let segment_id = segment.segment_id;
    if segment_id == 0 {
        return Err(box_err!("raft log segment ID is not assigned"));
    }
    let data = encode_segment(segment)?;
    publish_object(resources, segment_id, file_type, data).await?;
    Ok(segment_id)
}

async fn publish_object(
    resources: &RaftLogExportResources,
    object_id: u64,
    file_type: FileType,
    data: Bytes,
) -> Result<()> {
    if object_id == 0 {
        return Err(box_err!("raft log segment object ID is not assigned"));
    }
    let key = resources.dfs.file_key(object_id, file_type);
    let physical_size = data.len();
    resources
        .dfs
        .put_object(key.clone(), data, key)
        .await
        .map_err(|err| -> crate::Error { box_err!(err) })?;
    NATIVE_BR_RAFT_LOG_EXPORT_SEGMENT_PHYSICAL_BYTES.observe(physical_size as f64);
    Ok(())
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
    use kvproto::metapb::Region;
    use test_pd_client::TestPdClient;

    use super::*;
    use crate::store::{
        RAFT_INIT_LOG_INDEX,
        peer_storage::{load_last_peer_state, write_engine_meta},
        tests::new_test_export_engines as new_test_engines,
    };

    fn test_router(raft: rfengine::RfEngine) -> RaftRouter {
        let (peer_sender, peer_receiver) = crate::raft_router_peer_channel(0);
        std::thread::spawn(move || {
            while let Ok((region_id, message)) = peer_receiver.recv() {
                if let crate::store::PeerMsg::CasualMessage(CasualMessage::RaftLogExportState {
                    peer_id,
                    state,
                    callback,
                }) = *message
                {
                    let applied = load_last_peer_state(&raft, peer_id).is_some_and(|local_state| {
                        local_state.get_region().id == region_id
                            && apply_export_state(&raft, peer_id, local_state.get_region(), &state)
                                .is_ok()
                    });
                    callback(applied);
                }
            }
        });
        RaftRouter::new(peer_sender, tikv_util::mpsc::unbounded().0)
    }

    enum PublishEvent {
        PutStarted,
        ExportFinished(Result<CommittedLogBackupResults>),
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

    fn buffered_region(
        region_id: u64,
        peer_id: u64,
        state: RegionExportState,
        keyspace_id: u32,
    ) -> BufferedRegion {
        let exported_index = state.exported_index;
        BufferedRegion::new(
            RegionExportProgress {
                region: ExportRegion {
                    id: region_id,
                    epoch_version: 0,
                    start_key: Vec::new(),
                    end_key: Vec::new(),
                },
                peer_id,
                base_state: state,
                exported_index,
                dependencies: BTreeSet::new(),
                has_staged_entries: false,
            },
            keyspace_id,
        )
    }

    fn test_export_state(
        baseline_index: u64,
        exported_index: u64,
        end_segment_id: u64,
        marker: u64,
    ) -> RegionExportState {
        let mut state = RegionExportState::new();
        state.base_segment_id = marker;
        state.end_segment_id = end_segment_id;
        state.exported_index = exported_index;
        state.dependency_objects = vec![test_dependency(FileType::Sst, marker)].into();
        let mut baseline = RaftLogBaseline::new();
        baseline.index = baseline_index;
        baseline.snapshot_data = marker.to_le_bytes().to_vec();
        state.set_baseline(baseline);
        state
    }

    #[test]
    fn test_export_state_join_is_a_semilattice() {
        let farther = test_export_state(5, 12, 12, 1);
        let newer_baseline = test_export_state(8, 10, 20, 2);
        let newest_baseline = test_export_state(9, 12, 18, 3);

        let crossed = join_export_states(&farther, &newer_baseline).unwrap();
        assert_eq!(crossed.get_baseline().index, 5);
        assert_eq!(crossed.exported_index, 12);
        assert_eq!(crossed.end_segment_id, 20);
        assert_eq!(crossed.dependency_objects, farther.dependency_objects);

        assert_eq!(
            join_export_states(&farther, &newer_baseline).unwrap(),
            join_export_states(&newer_baseline, &farther).unwrap()
        );
        assert_eq!(join_export_states(&farther, &farther).unwrap(), farther);

        let left_associative = join_export_states(&crossed, &newest_baseline).unwrap();
        let right_associative = join_export_states(
            &farther,
            &join_export_states(&newer_baseline, &newest_baseline).unwrap(),
        )
        .unwrap();
        assert_eq!(left_associative, right_associative);
        assert_eq!(left_associative.get_baseline().index, 9);
        assert_eq!(left_associative.exported_index, 12);
        assert_eq!(left_associative.end_segment_id, 20);
        assert_eq!(
            left_associative.dependency_objects,
            newest_baseline.dependency_objects
        );
    }

    #[test]
    fn test_baseline_free_state_is_valid_and_invalidates_older_baseline() {
        let old_baseline = test_export_state(5, 12, 12, 1);
        let mut invalidation = RegionExportState::new();
        invalidation.exported_index = 12;

        assert!(export_state_is_valid(&invalidation));
        assert!(!export_state_is_ready(&invalidation, 0));
        let invalidated = join_export_states(&old_baseline, &invalidation).unwrap();
        assert!(!invalidated.has_baseline());

        let replacement = test_export_state(12, 12, 10, 2);
        let restored = join_export_states(&invalidated, &replacement).unwrap();
        assert_eq!(restored.get_baseline().index, 12);
        assert_eq!(restored.end_segment_id, 12);
    }

    #[test]
    fn test_segment_round_trip_and_checksum() {
        let mut entry = Entry::default();
        entry.index = 12;
        entry.term = 3;
        entry.context = vec![5].into();
        entry.data = b"data".to_vec().into();

        let mut segment = RaftEntrySegment::new();
        segment.version = RAFT_ENTRY_SEGMENT_VERSION;
        segment.segment_id = 42;
        segment.cluster_id = 7;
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
        for (region_id, index) in [(1, 10), (3, 20), (3, 21), (7, 30)] {
            let mut entry = RaftEntryRecord::new();
            entry.region_id = region_id;
            entry.index = index;
            entry.data = vec![region_id as u8; 4096];
            segment.entries.push(entry);
        }

        let uncompressed =
            encode_segment_data_file(&mut segment, rfengine::CompressionType::NoCompression)
                .unwrap();
        let compressed =
            encode_segment_data_file(&mut segment, rfengine::CompressionType::Lz4Compression)
                .unwrap();
        assert!(compressed.data.len() < uncompressed.data.len());
        assert_eq!(segment.entries.len(), 4);

        for (encoded, compression_type) in [
            (uncompressed, rfengine::CompressionType::NoCompression),
            (compressed, rfengine::CompressionType::Lz4Compression),
        ] {
            let mut file = RaftEntrySegmentDataFile::new();
            file.id = segment.segment_id;
            file.compression_type = compression_type.to();
            file.region_blocks = encoded.region_blocks.into();
            assert_eq!(
                file.region_blocks
                    .iter()
                    .map(|block| block.region_id)
                    .collect::<Vec<_>>(),
                vec![1, 3, 7]
            );

            let requested = BTreeSet::from([3]);
            let range = segment_data_file_range(&file, &requested).unwrap().unwrap();
            let decoded = decode_segment_data_file(
                &encoded.data[range.start as usize..range.end as usize],
                &file,
                range.start,
                &requested,
            )
            .unwrap();
            assert_eq!(decoded.cluster_id, 7);
            assert_eq!(decoded.entries.len(), 2);
            assert!(decoded.entries.iter().all(|entry| entry.region_id == 3));

            let mut corrupted = encoded.data.to_vec();
            corrupted[range.end as usize - 1] ^= 1;
            decode_segment_data_file(
                &corrupted[range.start as usize..range.end as usize],
                &file,
                range.start,
                &requested,
            )
            .unwrap_err();

            let envelope = segment_data_file_range(&file, &BTreeSet::from([1, 7]))
                .unwrap()
                .unwrap();
            assert_eq!(envelope, 0..encoded.data.len() as u64);
            assert_eq!(
                decode_segment_data_file(&encoded.data, &file, 0, &BTreeSet::from([1, 7]))
                    .unwrap()
                    .entries
                    .len(),
                2
            );

            decode_segment_data_file(&encoded.data[1..], &file, 1, &BTreeSet::from([1, 3, 7]))
                .unwrap_err();
        }
    }

    #[test]
    fn test_segment_data_file_requires_region_order() {
        let mut segment = RaftEntrySegment::new();
        segment.version = RAFT_ENTRY_SEGMENT_VERSION;
        segment.segment_id = 42;
        for region_id in [2, 1] {
            let mut entry = RaftEntryRecord::new();
            entry.region_id = region_id;
            entry.index = 10;
            segment.entries.push(entry);
        }

        encode_segment_data_file(&mut segment, rfengine::CompressionType::Lz4Compression)
            .unwrap_err();
        assert_eq!(segment.entries.len(), 2);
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
        baseline.index = 10;
        let mut first_region = Region::default();
        first_region.id = 1;
        let mut first_state = RegionExportState::new();
        first_state.exported_index = 10;
        progress_buffer
            .regions
            .insert(1, buffered_region(1, 11, first_state, 10));
        progress_buffer.stage_baseline(&first_region, baseline);

        let mut first_entry = Entry::default();
        first_entry.index = 11;
        let first_record = record_entry(first_region.id, &first_entry);
        progress_buffer.stage_entries(
            first_region.id,
            vec![first_record],
            first_entry.index,
            Vec::new(),
        );

        let mut second_state = RegionExportState::new();
        second_state.base_segment_id = 8;
        let mut second_baseline = RaftLogBaseline::new();
        second_baseline.index = 19;
        second_state.set_baseline(second_baseline);
        let mut second_entry = Entry::default();
        second_entry.index = 20;
        let second_record = record_entry(2, &second_entry);
        second_state.exported_index = second_entry.index;
        progress_buffer
            .regions
            .insert(2, buffered_region(2, 22, second_state, 10));
        progress_buffer.stage_entries(2, vec![second_record], second_entry.index, Vec::new());

        let mut baseline_only_state = RegionExportState::new();
        baseline_only_state.exported_index = 30;
        let mut baseline = RaftLogBaseline::new();
        baseline.index = 30;
        baseline_only_state.set_baseline(baseline);
        progress_buffer
            .regions
            .insert(3, buffered_region(3, 33, baseline_only_state, 10));

        assert_eq!(
            progress_buffer.regions[&1]
                .progress
                .base_state
                .get_baseline()
                .index,
            10
        );
        assert_eq!(progress_buffer.regions[&1].entries.len(), 1);
        assert_eq!(progress_buffer.regions[&2].entries.len(), 1);
        assert!(progress_buffer.regions[&3].entries.is_empty());
        assert_eq!(progress_buffer.regions.len(), 3);

        let frozen = progress_buffer.freeze();
        assert!(progress_buffer.regions.is_empty());
        assert_eq!(frozen.entry_segments.len(), 1);
        assert_eq!(frozen.entry_segments[&10].entries.len(), 2);
        assert_eq!(frozen.entry_segments[&10].entries[0].region_id, 1);
        assert_eq!(frozen.entry_segments[&10].entries[1].region_id, 2);
        let mut completed = frozen
            .complete_states(42)
            .into_iter()
            .map(|completed| {
                (
                    completed.region.id,
                    completed.peer_id,
                    completed.state.base_segment_id,
                    completed.state.end_segment_id,
                    completed.state.exported_index,
                )
            })
            .collect::<Vec<_>>();
        completed.sort_unstable();
        assert_eq!(
            completed,
            vec![(1, 11, 42, 42, 11), (2, 22, 8, 42, 20), (3, 33, 0, 0, 30),]
        );
    }

    #[test]
    fn test_reenabled_progress_keeps_its_generation() {
        let (engines, _dir) = new_test_engines();
        let region = load_last_peer_state(&engines.raft, 1)
            .unwrap()
            .take_region();
        let mut old = test_export_state(5, 12, 12, 1);
        old.generation = 7;
        apply_export_state(&engines.raft, 1, &region, &old).unwrap();
        let mut progress = RegionExportProgress::load(&engines.raft, 1, &region, 5, 8).unwrap();
        assert!(!progress.has_baseline());
        assert_eq!(progress.exported_index, 5);
        let mut baseline = RaftLogBaseline::new();
        baseline.index = 10;
        progress.stage_baseline(baseline);
        let state = progress.export_state(0);
        assert_eq!(state.generation, 8);
        join_export_states(&old, &state).unwrap_err();
    }

    #[test]
    fn test_export_committed_logs_publishes_requested_advances() {
        let baseline_count = NATIVE_BR_RAFT_LOG_EXPORT_BASELINE_COUNTER.get();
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
        let (baseline_region, _) = decode_snap_data(&state.get_baseline().snapshot_data).unwrap();
        assert_eq!(baseline_region.id, advance.region_id);
        assert_eq!(state.get_baseline().index, RAFT_INIT_LOG_INDEX);
        assert_eq!(state.base_segment_id, 0);
        assert_eq!(state.end_segment_id, 0);
        assert!(NATIVE_BR_RAFT_LOG_EXPORT_BASELINE_COUNTER.get() > baseline_count);
        assert!(
            NATIVE_BR_RAFT_LOG_EXPORT_RFENGINE_WRITE_DURATION_SECONDS.get_sample_count()
                > rfengine_write_count
        );
        worker.stop();
    }

    #[test]
    fn test_export_returns_ready_and_new_regions_in_one_request() {
        let (engines, _dir) = new_test_engines();
        let template = load_engine_meta(&engines.raft, 1, 1).unwrap();
        let index = RAFT_INIT_LOG_INDEX + 1;
        let mut wb = rfengine::WriteBatch::new();
        for id in [1, 2, 3] {
            let mut meta = template.clone();
            meta.id = id;
            write_engine_meta(&mut wb, id, &meta);
            let region = region_from_shard_meta(&meta);
            crate::store::peer_storage::write_peer_state(
                &mut wb,
                id,
                &region,
                kvproto::raft_serverpb::PeerState::Normal,
                None,
            );
            let mut entry = Entry::default();
            entry.index = index;
            entry.term = 1;
            entry.data = vec![7; 32].into();
            wb.append_raft_log(id, id, 0, &entry);
        }
        engines.raft.write(wb).unwrap();

        let mut worker = tikv_util::worker::LazyWorker::new("test-export-complete-results");
        let scheduler = worker.scheduler();
        let runner = RaftLogExportRunner::new(
            engines.raft.clone(),
            engines.kv.clone(),
            Arc::new(InMemFs::new()),
            Arc::new(TestPdClient::new(1, false)),
            1,
            1, // Each Region exceeds the automatic publish threshold.
            rfengine::CompressionType::Lz4Compression,
            scheduler.clone(),
            test_router(engines.raft.clone()),
        );
        assert!(worker.start_with_timer(runner));

        // Missing metadata must fail immediately, before preparing later Regions.
        let (tx, rx) = std::sync::mpsc::channel();
        scheduler
            .schedule_force(RaftLogExportTask::ExportCommittedLogs(
                [4, 2]
                    .map(|id| ExportAdvance {
                        region_id: id,
                        peer_id: id,
                        commit_index: index,
                    })
                    .to_vec(),
                Box::new(move |result| tx.send(result).unwrap()),
            ))
            .unwrap();
        let results = rx.recv_timeout(Duration::from_secs(5)).unwrap().unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].0, 4);
        assert!(
            results[0]
                .1
                .as_ref()
                .unwrap_err()
                .to_string()
                .contains("metadata is missing")
        );
        assert!(load_export_state(&engines.raft, 2).unwrap().is_none());

        // First publish one Region, then mix its skipped advance with new ones.
        // Repeating the full request must also return every already-ready state.
        for ids in [&[1][..], &[1, 2, 3][..], &[1, 2, 3][..]] {
            let advances: Vec<_> = ids
                .iter()
                .map(|&id| ExportAdvance {
                    region_id: id,
                    peer_id: id,
                    commit_index: index,
                })
                .collect();
            let (tx, rx) = std::sync::mpsc::channel();
            scheduler
                .schedule_force(RaftLogExportTask::ExportCommittedLogs(
                    advances.clone(),
                    Box::new(move |result| tx.send(result).unwrap()),
                ))
                .unwrap();
            let results = rx.recv_timeout(Duration::from_secs(5)).unwrap().unwrap();
            assert_eq!(results.len(), ids.len());
            for (id, result) in results {
                let export = result.unwrap();
                assert_eq!(export.region_id, id);
                assert_eq!(export.get_state().exported_index, index);
            }
        }

        // Do not reuse a published state after export stops or metadata disappears.
        let mut meta = template;
        meta.id = 3;
        meta.set_property(
            crate::store::export_control::EXPORT_CONTROL_KEY,
            &ExportControl::default().encode(),
        );
        let mut wb = rfengine::WriteBatch::new();
        write_engine_meta(&mut wb, 3, &meta);
        engines.raft.write(wb).unwrap();
        let advances = [1, 3, 4].map(|id| ExportAdvance {
            region_id: id,
            peer_id: id,
            commit_index: index,
        });
        let (tx, rx) = std::sync::mpsc::channel();
        scheduler
            .schedule_force(RaftLogExportTask::ExportCommittedLogs(
                advances.to_vec(),
                Box::new(move |result| tx.send(result).unwrap()),
            ))
            .unwrap();
        let results = rx.recv_timeout(Duration::from_secs(5)).unwrap().unwrap();
        assert_eq!(results.len(), 1);
        let (id, result) = results.into_iter().next().unwrap();
        assert_eq!(id, 3);
        let crate::Error::ExportNotReady {
            region_id,
            peer_id,
            message,
        } = result.unwrap_err()
        else {
            panic!("expected a structured preparation error");
        };
        assert_eq!((region_id, peer_id), (3, 3));
        assert!(message.contains("export is stopped"));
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
            scheduler.clone(),
            test_router(engines.raft.clone()),
        );
        assert!(worker.start_with_timer(runner));
        let mut advance = ExportAdvance {
            region_id: 1,
            peer_id: 1,
            commit_index: RAFT_INIT_LOG_INDEX,
        };
        let initial_index = RAFT_INIT_LOG_INDEX + 1;
        let mut initial_entry = Entry::default();
        initial_entry.index = initial_index;
        initial_entry.term = 1;
        initial_entry.data = b"initial publication".to_vec().into();
        let mut wb = rfengine::WriteBatch::new();
        wb.append_raft_log(advance.peer_id, advance.region_id, 0, &initial_entry);
        engines.raft.write(wb).unwrap();
        advance.commit_index = initial_index;

        // Start publishing the initial entry and hold its data-file PUT active.
        scheduler
            .schedule_force(RaftLogExportTask::Advance(advance))
            .unwrap();
        let (initial_export_tx, initial_export_rx) = std::sync::mpsc::channel();
        scheduler
            .schedule_force(RaftLogExportTask::ExportCommittedLogs(
                vec![advance],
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
        let next_index = initial_index + 1;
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
                vec![advance],
                Box::new(move |result| {
                    event_tx.send(PublishEvent::ExportFinished(result)).unwrap();
                }),
            ))
            .unwrap();

        // Completing the first data file and main segment must happen before the
        // later export returns.
        put_permits.send(true).unwrap();
        assert!(matches!(
            event_rx.recv_timeout(Duration::from_secs(5)).unwrap(),
            PublishEvent::PutStarted
        ));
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
            PublishEvent::ExportFinished(result) => {
                let states = result.unwrap();
                assert_eq!(states.len(), 1);
                assert_eq!(states[0].0, advance.region_id);
                assert_eq!(
                    states[0].1.as_ref().unwrap().get_state().exported_index,
                    next_index
                );
            }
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
            scheduler.clone(),
            test_router(engines.raft.clone()),
        );
        assert!(worker.start_with_timer(runner));
        let mut advance = ExportAdvance {
            region_id: 1,
            peer_id: 1,
            commit_index: RAFT_INIT_LOG_INDEX,
        };
        let initial_index = RAFT_INIT_LOG_INDEX + 1;
        let mut initial_entry = Entry::default();
        initial_entry.index = initial_index;
        initial_entry.term = 1;
        initial_entry.data = b"initial publication".to_vec().into();
        let mut wb = rfengine::WriteBatch::new();
        wb.append_raft_log(advance.peer_id, advance.region_id, 0, &initial_entry);
        engines.raft.write(wb).unwrap();
        advance.commit_index = initial_index;

        scheduler
            .schedule_force(RaftLogExportTask::Advance(advance))
            .unwrap();
        let (initial_export_tx, initial_export_rx) = std::sync::mpsc::channel();
        scheduler
            .schedule_force(RaftLogExportTask::ExportCommittedLogs(
                vec![advance],
                Box::new(move |result| {
                    initial_export_tx.send(result).unwrap();
                }),
            ))
            .unwrap();
        assert!(matches!(
            event_rx.recv_timeout(Duration::from_secs(5)).unwrap(),
            PublishEvent::PutStarted
        ));

        let next_index = initial_index + 1;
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
                vec![advance],
                Box::new(move |result| {
                    next_export_tx.send(result).unwrap();
                }),
            ))
            .unwrap();

        put_permits.send(false).unwrap();
        let failures = initial_export_rx
            .recv_timeout(Duration::from_secs(5))
            .unwrap()
            .unwrap();
        assert_eq!(failures.len(), 1);
        assert_eq!(failures[0].0, advance.region_id);
        assert!(
            failures[0]
                .1
                .as_ref()
                .unwrap_err()
                .to_string()
                .contains("publish failed")
        );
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
    fn test_export_returns_publish_snapshot_when_control_changes() {
        let (engines, _dir) = new_test_engines();
        let (event_tx, event_rx) = std::sync::mpsc::channel();
        let (dfs, put_permits) = ControlledPutDfs::new(event_tx);
        let mut worker = tikv_util::worker::LazyWorker::new("test-export-invalidated");
        let scheduler = worker.scheduler();
        let runner = RaftLogExportRunner::new(
            engines.raft.clone(),
            engines.kv.clone(),
            Arc::new(dfs),
            Arc::new(TestPdClient::new(1, false)),
            1,
            256 * 1024 * 1024,
            rfengine::CompressionType::Lz4Compression,
            scheduler.clone(),
            test_router(engines.raft.clone()),
        );
        assert!(worker.start_with_timer(runner));
        let advance = ExportAdvance {
            region_id: 1,
            peer_id: 1,
            commit_index: RAFT_INIT_LOG_INDEX + 1,
        };
        let mut entry = Entry::default();
        entry.index = advance.commit_index;
        entry.term = 1;
        entry.data = b"publication interrupted by export control".to_vec().into();
        let mut wb = rfengine::WriteBatch::new();
        wb.append_raft_log(1, 1, 0, &entry);
        engines.raft.write(wb).unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        scheduler
            .schedule_force(RaftLogExportTask::ExportCommittedLogs(
                vec![advance],
                Box::new(move |result| tx.send(result).unwrap()),
            ))
            .unwrap();
        assert!(matches!(
            event_rx.recv_timeout(Duration::from_secs(5)).unwrap(),
            PublishEvent::PutStarted
        ));

        // Stop export while the data object is still being written. The callback
        // must return the captured publish snapshot, not reload the newer control.
        let mut meta = load_engine_meta(&engines.raft, engines.raft.get_engine_id(), 1).unwrap();
        meta.set_property(
            crate::store::export_control::EXPORT_CONTROL_KEY,
            &ExportControl::default().encode(),
        );
        let mut wb = rfengine::WriteBatch::new();
        write_engine_meta(&mut wb, 1, &meta);
        engines.raft.write(wb).unwrap();
        put_permits.send(true).unwrap();
        assert!(matches!(
            event_rx.recv_timeout(Duration::from_secs(5)).unwrap(),
            PublishEvent::PutStarted
        ));
        put_permits.send(true).unwrap();
        let results = rx.recv_timeout(Duration::from_secs(5)).unwrap().unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].0, 1);
        let export = results[0].1.as_ref().unwrap();
        assert_eq!(export.region_id, 1);
        assert_eq!(export.get_state().exported_index, advance.commit_index);
        assert!(export.get_state().has_baseline());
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
            scheduler.clone(),
            test_router(engines.raft.clone()),
        );
        assert!(worker.start_with_timer(runner));
        let advance = ExportAdvance {
            region_id: 1,
            peer_id: 1,
            commit_index: RAFT_INIT_LOG_INDEX + 1,
        };
        let mut entry = Entry::default();
        entry.index = advance.commit_index;
        entry.term = 1;
        entry.data = b"failed publication".to_vec().into();
        let mut wb = rfengine::WriteBatch::new();
        wb.append_raft_log(advance.peer_id, advance.region_id, 0, &entry);
        engines.raft.write(wb).unwrap();
        scheduler
            .schedule_force(RaftLogExportTask::Advance(advance))
            .unwrap();
        pd.trigger_tso_failure();
        let (first_tx, first_rx) = std::sync::mpsc::channel();
        scheduler
            .schedule_force(RaftLogExportTask::ExportCommittedLogs(
                vec![advance],
                Box::new(move |result| {
                    first_tx.send(result).unwrap();
                }),
            ))
            .unwrap();
        let failures = first_rx
            .recv_timeout(Duration::from_secs(5))
            .unwrap()
            .unwrap();
        assert_eq!(failures.len(), 1);
        assert_eq!(failures[0].0, advance.region_id);
        assert!(
            failures[0]
                .1
                .as_ref()
                .unwrap_err()
                .to_string()
                .contains("tso error")
        );
        let baseline_state = wait_export_state(&engines.raft, advance.peer_id, |state| {
            state.exported_index == RAFT_INIT_LOG_INDEX
        });
        assert_eq!(baseline_state.get_baseline().index, RAFT_INIT_LOG_INDEX);
        assert_eq!(baseline_state.base_segment_id, 0);
        assert_eq!(baseline_state.end_segment_id, 0);

        let (retry_tx, retry_rx) = std::sync::mpsc::channel();
        scheduler
            .schedule_force(RaftLogExportTask::ExportCommittedLogs(
                vec![advance],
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
