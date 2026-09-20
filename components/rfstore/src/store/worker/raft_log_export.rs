// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet, HashMap},
    fmt::{Display, Formatter},
    io,
    ops::Range,
    sync::Arc,
    time::Duration,
};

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
use tikv_util::{
    box_err,
    codec::bytes::{encode_bytes, encode_bytes_maybe_empty},
    error, info,
    worker::{Runnable, RunnableWithTimer, Scheduler},
};

use crate::{
    RaftRouter, RaftStoreRouter, Result,
    store::{
        CasualMessage, PeerTag, ProposalContext, RegionIdVer,
        export_control::ExportControl,
        export_state::{ExportCursor, ExportStateChanges, ExportStateUpdate},
        metrics::{
            NATIVE_BR_RAFT_LOG_EXPORT_BASELINE_COUNTER,
            NATIVE_BR_RAFT_LOG_EXPORT_SEGMENT_PHYSICAL_BYTES,
        },
        peer_storage::{encode_snap_data, load_engine_meta},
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
    pub(crate) flush: bool,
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
    StatesUpdated(ExportStateChanges),
    PublishFinished(Result<()>),
}

impl Display for RaftLogExportTask {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Advance(advance) => Display::fmt(advance, f),
            Self::StatesUpdated(_) => f.write_str("observe rfstore export states"),
            Self::PublishFinished(_) => f.write_str("finish raft log export upload"),
        }
    }
}

fn encode_segment(segment: &mut RaftEntrySegment) -> Bytes {
    segment.checksum = 0;
    let mut checksum_writer = crc32c::Crc32cWriter::new(io::sink());
    segment.write_to_writer(&mut checksum_writer).unwrap();
    segment.checksum = checksum_writer.crc32c();
    segment.write_to_bytes().unwrap().into()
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
struct PreparedDataFile {
    data: Bytes,
    region_blocks: Vec<RaftEntrySegmentRegionBlock>,
}

fn append_segment_region_block(
    data: &mut Vec<u8>,
    region_blocks: &mut Vec<RaftEntrySegmentRegionBlock>,
    region_id: u64,
    entries: &[Entry],
    cluster_id: u64,
    compression_type: rfengine::CompressionType,
) {
    let mut block_segment = RaftEntrySegment::new();
    block_segment.version = RAFT_ENTRY_SEGMENT_VERSION;
    block_segment.cluster_id = cluster_id;
    block_segment.entries = entries
        .iter()
        .map(|entry| record_entry(region_id, entry))
        .collect::<Vec<_>>()
        .into();
    let encoded = encode_segment(&mut block_segment);
    let mut region_block = RaftEntrySegmentRegionBlock::new();
    region_block.region_id = region_id;
    region_block.compressed_offset = data.len() as u64;
    match compression_type {
        rfengine::CompressionType::NoCompression => data.extend_from_slice(&encoded),
        rfengine::CompressionType::Lz4Compression => {
            rfengine::compress_lz4(&encoded, data)
                .expect("compressing a bounded Raft log segment must succeed");
        }
    }
    region_block.compressed_length = data.len() as u64 - region_block.compressed_offset;
    region_blocks.push(region_block);
}

/// Selects the single byte range containing every requested Region in a data
/// file.
///
/// The envelope may include unrequested blocks between selected offsets, so
/// each data file needs at most one object-store range request.
pub fn segment_data_file_range(
    file: &RaftEntrySegmentDataFile,
    region_ids: &BTreeSet<u64>,
) -> Result<Option<Range<u64>>> {
    let mut selected_range: Option<Range<u64>> = None;
    for block in file
        .region_blocks
        .iter()
        .filter(|block| region_ids.contains(&block.region_id))
    {
        let block_end = block
            .compressed_offset
            .checked_add(block.compressed_length)
            .ok_or_else(|| -> crate::Error {
                box_err!("raft entry segment data file {} is too large", file.id)
            })?;
        selected_range = Some(match selected_range {
            Some(range) => range.start.min(block.compressed_offset)..range.end.max(block_end),
            None => block.compressed_offset..block_end,
        });
    }
    Ok(selected_range)
}

fn decompress_segment_block(data: &[u8], compression_type: u32) -> Result<Cow<'_, [u8]>> {
    if compression_type == rfengine::CompressionType::NoCompression.to() {
        return Ok(Cow::Borrowed(data));
    }
    let decompressed =
        rfengine::decompress_lz4(data).map_err(|err| -> crate::Error { box_err!(err) })?;
    Ok(Cow::Owned(decompressed))
}

/// Decodes requested Region blocks from an indexed byte range.
/// Blocks carried only because they fall inside the range envelope are not
/// decompressed.
pub fn decode_segment_data_file(
    data: &[u8],
    file: &RaftEntrySegmentDataFile,
    range_start: u64,
    region_ids: &BTreeSet<u64>,
) -> Result<RaftEntrySegment> {
    let mut selected_blocks = file
        .region_blocks
        .iter()
        .filter(|block| region_ids.contains(&block.region_id))
        .collect::<Vec<_>>();
    selected_blocks.sort_unstable_by_key(|block| block.compressed_offset);

    let mut decoded = RaftEntrySegment::new();
    decoded.version = RAFT_ENTRY_SEGMENT_VERSION;
    for block in selected_blocks {
        let relative_start = block
            .compressed_offset
            .checked_sub(range_start)
            .ok_or_else(|| -> crate::Error {
                box_err!(
                    "raft entry segment data file {} does not contain region {}",
                    file.id,
                    block.region_id
                )
            })?;
        let relative_end = relative_start
            .checked_add(block.compressed_length)
            .ok_or_else(|| -> crate::Error {
                box_err!("raft entry segment data file {} is too large", file.id)
            })?;
        if relative_end > data.len() as u64 {
            return Err(box_err!(
                "raft entry segment data file {} does not contain region {}",
                file.id,
                block.region_id
            ));
        }
        let compressed = &data[relative_start as usize..relative_end as usize];
        let uncompressed = decompress_segment_block(compressed, file.compression_type)?;
        let mut block_segment = decode_segment(&uncompressed)?;
        if decoded.entries.is_empty() {
            decoded.cluster_id = block_segment.cluster_id;
        }
        append_repeated(
            &mut decoded.entries,
            std::mem::take(&mut block_segment.entries).into_vec(),
        );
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
pub fn restore_entry(record: RaftEntryRecord) -> Entry {
    let entry_type = eraftpb::EntryType::from_i32(record.entry_type as i32).unwrap();
    let mut entry = Entry::default();
    entry.index = record.index;
    entry.term = record.term;
    entry.set_entry_type(entry_type);
    if record.proposal_context != 0 {
        entry.context = vec![record.proposal_context as u8].into();
    }
    entry.data = record.data.into();
    entry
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

fn to_dependencies(dependencies: impl IntoIterator<Item = (u32, u64)>) -> Vec<FileDependency> {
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
}

// Ingest is encoded as an engine-meta ChangeSet. Replaying its ingest_files
// opens the referenced SST/blob objects, while replaying a txn-file command
// opens its chunks. Flush and compaction also use engine-meta ChangeSets, but
// their files are physical outputs rather than entry dependencies.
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

pub(crate) type RaftLogExportScheduler = Scheduler<RaftLogExportTask>;

#[derive(Clone)]
struct RegionExportProgress {
    region_id: u64,
    peer_id: u64,
    generation: u64,
    epoch_version: u64,
    exported_index: u64,
    dependencies: BTreeSet<(u32, u64)>,
    has_staged_entries: bool,
}

impl RegionExportProgress {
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
                .map(|dep| (dep.file_type, dep.file_id)),
        );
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
    entries: Vec<Entry>,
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
    entries: Vec<Entry>,
    dependencies: Vec<FileDependency>,
}

fn estimated_record_size(region_id: u64, entry: &Entry) -> usize {
    let region_id_size =
        protobuf::rt::value_size(1, region_id, protobuf::wire_format::WireTypeVarint) as usize;
    region_id_size.saturating_add(entry.compute_size() as usize)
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

    fn stage_entries(
        &mut self,
        region_id: u64,
        entries: Vec<Entry>,
        exported_index: u64,
        dependencies: Vec<FileDependency>,
    ) {
        let has_entries = !entries.is_empty();
        let estimated_size = entries.iter().fold(0usize, |size, entry| {
            size.saturating_add(estimated_record_size(region_id, entry))
        });
        let buffered = self.regions.get_mut(&region_id).unwrap();
        if buffered.entries.is_empty() {
            buffered.entries = entries;
        } else {
            buffered.entries.extend(entries);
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
                fetched.entries,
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

    fn freeze(&mut self, compression_type: rfengine::CompressionType) -> PreparedPublication {
        let cluster_id = self.cluster_id;
        let mut data_files = BTreeMap::new();
        let mut states = HashMap::new();
        let mut regions = std::mem::take(&mut self.regions)
            .into_iter()
            .collect::<Vec<_>>();
        regions.sort_unstable_by_key(|(region_id, buffered)| (buffered.keyspace_id, *region_id));
        let mut current_keyspace_id = None;
        let mut data = Vec::new();
        let mut region_blocks = Vec::new();
        for (region_id, buffered) in regions {
            if !buffered.entries.is_empty() {
                if current_keyspace_id != Some(buffered.keyspace_id) {
                    if let Some(keyspace_id) = current_keyspace_id {
                        data_files.insert(
                            keyspace_id,
                            PreparedDataFile {
                                data: std::mem::take(&mut data).into(),
                                region_blocks: std::mem::take(&mut region_blocks),
                            },
                        );
                    }
                    current_keyspace_id = Some(buffered.keyspace_id);
                }
                append_segment_region_block(
                    &mut data,
                    &mut region_blocks,
                    region_id,
                    &buffered.entries,
                    cluster_id,
                    compression_type,
                );
            }
            states.insert(region_id, buffered.progress);
        }
        if let Some(keyspace_id) = current_keyspace_id {
            data_files.insert(
                keyspace_id,
                PreparedDataFile {
                    data: data.into(),
                    region_blocks,
                },
            );
        }
        self.estimated_size = 0;
        PreparedPublication {
            cluster_id,
            compression_type: compression_type.to(),
            data_files,
            states,
            object_ids: tokio::sync::OnceCell::new(),
        }
    }
}

struct PreparedPublication {
    cluster_id: u64,
    compression_type: u32,
    data_files: BTreeMap<u32, PreparedDataFile>,
    states: HashMap<u64, RegionExportProgress>,
    object_ids: tokio::sync::OnceCell<PublishObjectIds>,
}

impl PreparedPublication {
    fn render_segment(&self, object_ids: &PublishObjectIds) -> RaftEntrySegment {
        let mut segment = RaftEntrySegment::new();
        segment.version = RAFT_ENTRY_SEGMENT_VERSION;
        segment.segment_id = object_ids.segment_id;
        segment.cluster_id = self.cluster_id;
        for (keyspace_id, encoded) in &self.data_files {
            let mut data_file = RaftEntrySegmentDataFile::new();
            data_file.id = object_ids.data_file_ids[keyspace_id];
            data_file.compression_type = self.compression_type;
            data_file.region_blocks = encoded.region_blocks.clone().into();
            let mut segment_data = RaftEntrySegmentData::new();
            segment_data.keyspace_id = *keyspace_id;
            segment_data.data_files.push(data_file);
            segment.segment_data.push(segment_data);
        }
        segment
    }

    fn publish_updates(&self, router: &RaftRouter, segment_id: u64) {
        for progress in self.states.values() {
            router.send_casual_msg(
                progress.region_id,
                CasualMessage::RaftLogExportState {
                    peer_id: progress.peer_id,
                    generation: progress.generation,
                    update: ExportStateUpdate::Published {
                        segment_id: if progress.has_staged_entries {
                            segment_id
                        } else {
                            0
                        },
                        exported_index: progress.exported_index,
                        new_file_deps: to_dependencies(progress.dependencies.iter().copied()),
                    },
                },
            );
        }
    }

    fn report_error(&self, router: &RaftRouter, error: &crate::Error) {
        for progress in self.states.values() {
            router.send_casual_msg(
                progress.region_id,
                CasualMessage::RaftLogExportFailed {
                    peer_id: progress.peer_id,
                    error: Box::new(crate::Error::ExportNotReady {
                        region_id: progress.region_id,
                        peer_id: progress.peer_id,
                        message: error.to_string(),
                    }),
                },
            );
        }
    }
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
        for entry in &entries {
            let metadata =
                entry_export_metadata(tag, entry, &mut encryption_state, &mut decryption_buf)?;
            for dependency in metadata.dependencies {
                let dependency = (dependency.file_type, dependency.file_id);
                dependencies.insert(dependency);
            }
        }
        Ok(FetchedEntries {
            entries,
            dependencies: to_dependencies(dependencies),
        })
    }
}

struct PublishObjectIds {
    segment_id: u64,
    data_file_ids: BTreeMap<u32, u64>,
}

struct PublishLifecycle {
    prepared: Arc<PreparedPublication>,
    retry_pending: bool,
}

pub(crate) struct RaftLogExportRunner {
    resources: RaftLogExportResources,
    scheduler: RaftLogExportScheduler,
    segment_target_size: usize,
    progress_buffer: ProgressBuffer,
    publish: Option<PublishLifecycle>,
    flush_requested: bool,
    exported_indexes: HashMap<u64, ExportCursor>,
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
            flush_requested: false,
            exported_indexes: HashMap::new(),
            router,
        }
    }

    fn prepare_export(&mut self, advance: ExportAdvance) -> Result<()> {
        let shard_meta = load_export_shard_meta(&self.resources.raft, advance)?;
        let control = ExportControl::from_meta(&shard_meta);
        if !control.is_running() {
            self.progress_buffer.remove_region(advance.region_id);
            return Err(crate::Error::ExportNotReady {
                region_id: advance.region_id,
                peer_id: advance.peer_id,
                message: "export is stopped".to_owned(),
            });
        }
        let region = region_from_shard_meta(&shard_meta);
        let buffered = self.progress_buffer.regions.get(&advance.region_id);
        if buffered.is_some_and(|buffered| {
            let progress = &buffered.progress;
            progress.peer_id != advance.peer_id
                || progress.generation != control.generation
                || progress.epoch_version != shard_meta.ver
        }) {
            self.progress_buffer.remove_region(advance.region_id);
        }
        if !self
            .progress_buffer
            .regions
            .contains_key(&advance.region_id)
        {
            let cursor = self
                .exported_indexes
                .get(&advance.peer_id)
                .filter(|cursor| {
                    cursor.generation == control.generation
                        && cursor.epoch_version == shard_meta.ver
                });
            let exported_index = match cursor {
                Some(cursor) => cursor.exported_index,
                None => {
                    let mut baseline = RaftLogBaseline::new();
                    baseline.index = shard_meta.data_sequence;
                    baseline.snapshot_data =
                        encode_snap_data(&region, &shard_meta.to_change_set()).to_vec();
                    let mut new_base_state = RegionExportState::new();
                    new_base_state.exported_index = baseline.index;
                    new_base_state.generation = control.generation;
                    new_base_state.set_baseline(baseline);
                    let index = new_base_state.exported_index;
                    NATIVE_BR_RAFT_LOG_EXPORT_BASELINE_COUNTER.inc();
                    self.router.send_casual_msg(
                        advance.region_id,
                        CasualMessage::RaftLogExportState {
                            peer_id: advance.peer_id,
                            generation: control.generation,
                            update: ExportStateUpdate::NewBase { new_base_state },
                        },
                    );
                    index
                }
            };
            self.progress_buffer.regions.insert(
                advance.region_id,
                BufferedRegion::new(
                    RegionExportProgress {
                        region_id: advance.region_id,
                        peer_id: advance.peer_id,
                        generation: control.generation,
                        epoch_version: shard_meta.ver,
                        exported_index,
                        dependencies: BTreeSet::new(),
                        has_staged_entries: false,
                    },
                    shard_meta.range.keyspace_id,
                ),
            );
        }
        let resources = &self.resources;
        self.progress_buffer.advance(advance, |low, high| {
            resources.fetch_entries(advance.peer_id, &region, &shard_meta, low, high)
        })
    }

    fn maybe_publish(&mut self) {
        if self.publish.is_some() || self.progress_buffer.is_empty() {
            return;
        }
        if !self.flush_requested && !self.progress_buffer.is_full(self.segment_target_size) {
            return;
        }
        self.flush_requested = false;
        let prepared = Arc::new(self.progress_buffer.freeze(self.resources.compression_type));
        self.publish = Some(PublishLifecycle {
            prepared: prepared.clone(),
            retry_pending: false,
        });
        self.spawn_publish(prepared);
    }

    fn spawn_publish(&self, prepared: Arc<PreparedPublication>) {
        let resources = self.resources.clone();
        let router = self.router.clone();
        let scheduler = self.scheduler.clone();
        let runtime = resources.dfs.get_runtime().handle().clone();
        runtime.spawn(async move {
            let result = publish_prepared(resources, &prepared).await;
            match &result {
                Ok(segment_id) => prepared.publish_updates(&router, *segment_id),
                Err(error) => prepared.report_error(&router, error),
            }
            if let Err(err) =
                scheduler.schedule_force(RaftLogExportTask::PublishFinished(result.map(|_| ())))
            {
                error!("failed to finish raft log export upload"; "err" => ?err);
            }
        });
    }

    fn handle_publish_result(&mut self, outcome: Result<()>) {
        if let Err(error) = outcome {
            error!("raft log export upload failed"; "err" => ?error);
            self.publish.as_mut().unwrap().retry_pending = true;
            return;
        }
        self.publish = None;
        self.maybe_publish();
    }

    fn advance_export(&mut self, advance: ExportAdvance) {
        self.flush_requested |= advance.flush;
        if let Err(error) = self.prepare_export(advance) {
            self.router.send_casual_msg(
                advance.region_id,
                CasualMessage::RaftLogExportFailed {
                    peer_id: advance.peer_id,
                    error: Box::new(error),
                },
            );
        }
        self.maybe_publish();
    }
}

impl Runnable for RaftLogExportRunner {
    type Task = RaftLogExportTask;

    fn run(&mut self, task: RaftLogExportTask) {
        match task {
            RaftLogExportTask::PublishFinished(result) => self.handle_publish_result(result),
            RaftLogExportTask::Advance(advance) => self.advance_export(advance),
            RaftLogExportTask::StatesUpdated(changes) => {
                for (region_id, peer_id, cursor) in changes.progress {
                    if let Some(cursor) = cursor {
                        self.exported_indexes.insert(peer_id, cursor);
                        if let Some(buffered) = self.progress_buffer.regions.get_mut(&region_id) {
                            let progress = &mut buffered.progress;
                            if progress.peer_id == peer_id
                                && progress.generation == cursor.generation
                                && progress.epoch_version == cursor.epoch_version
                            {
                                progress.exported_index =
                                    progress.exported_index.max(cursor.exported_index);
                            }
                        }
                    } else {
                        self.exported_indexes.remove(&peer_id);
                        if self
                            .progress_buffer
                            .regions
                            .get(&region_id)
                            .is_some_and(|buffered| buffered.progress.peer_id == peer_id)
                        {
                            self.progress_buffer.remove_region(region_id);
                        }
                    }
                }
                for callback in changes.callbacks {
                    callback(());
                }
            }
        }
    }

    fn shutdown(&mut self) {
        info!("raft log export worker stopped";
            "staged_regions" => self.progress_buffer.regions.len());
    }
}

impl RunnableWithTimer for RaftLogExportRunner {
    fn on_timeout(&mut self) {
        let retry = self
            .publish
            .as_mut()
            .filter(|publish| publish.retry_pending)
            .map(|publish| {
                publish.retry_pending = false;
                publish.prepared.clone()
            });
        if let Some(prepared) = retry {
            self.spawn_publish(prepared);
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

async fn publish_prepared(
    resources: RaftLogExportResources,
    prepared: &PreparedPublication,
) -> Result<u64> {
    if prepared.data_files.is_empty() {
        return Ok(0);
    }
    let object_ids = prepared
        .object_ids
        .get_or_try_init(|| allocate_publish_object_ids(resources.pd.as_ref(), prepared))
        .await?;
    for (keyspace_id, encoded) in &prepared.data_files {
        let data_file_id = object_ids.data_file_ids[keyspace_id];
        publish_object(
            &resources,
            data_file_id,
            FileType::RaftLogSegmentData,
            encoded.data.clone(),
        )
        .await?;
    }

    let mut segment = prepared.render_segment(object_ids);
    let segment_data = encode_segment(&mut segment);
    publish_object(
        &resources,
        object_ids.segment_id,
        FileType::RaftLogSegment,
        segment_data,
    )
    .await?;
    Ok(object_ids.segment_id)
}

async fn publish_object(
    resources: &RaftLogExportResources,
    object_id: u64,
    file_type: FileType,
    data: Bytes,
) -> Result<()> {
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

async fn allocate_publish_object_ids(
    pd: &dyn PdClient,
    prepared: &PreparedPublication,
) -> Result<PublishObjectIds> {
    let count = prepared.data_files.len() as u32 + 1;
    let last_id = pd.batch_get_tso(count).await?.into_inner();
    let segment_id = last_id - u64::from(count - 1);
    let data_file_ids = prepared
        .data_files
        .keys()
        .enumerate()
        .map(|(offset, keyspace_id)| (*keyspace_id, segment_id + offset as u64 + 1))
        .collect();
    Ok(PublishObjectIds {
        segment_id,
        data_file_ids,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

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
        let encoded = encode_segment(&mut segment);
        let decoded = decode_segment(&encoded).unwrap();
        assert_eq!(decoded.segment_id, 42);
        assert_eq!(decoded.cluster_id, 7);
        let record = decoded.entries.into_vec().into_iter().next().unwrap();
        assert_eq!(restore_entry(record), entry);

        segment.version = RAFT_ENTRY_SEGMENT_VERSION + 1;
        decode_segment(&encode_segment(&mut segment)).unwrap_err();

        let mut corrupted = encoded.to_vec();
        *corrupted.last_mut().unwrap() ^= 1;
        decode_segment(&corrupted).unwrap_err();
    }

    #[test]
    fn test_segment_data_file_compression_round_trip() {
        let region_entries = |region_id, indexes: &[u64]| {
            (
                region_id,
                indexes
                    .iter()
                    .map(|index| {
                        let mut entry = Entry::new();
                        entry.index = *index;
                        entry.data = vec![region_id as u8; 4096].into();
                        entry
                    })
                    .collect::<Vec<_>>(),
            )
        };
        let regions = [
            region_entries(1, &[10]),
            region_entries(3, &[20, 21]),
            region_entries(7, &[30]),
        ];
        let encode = |compression_type| {
            let mut data = Vec::new();
            let mut region_blocks = Vec::new();
            for (region_id, entries) in &regions {
                append_segment_region_block(
                    &mut data,
                    &mut region_blocks,
                    *region_id,
                    entries,
                    7,
                    compression_type,
                );
            }
            PreparedDataFile {
                data: data.into(),
                region_blocks,
            }
        };

        let uncompressed = encode(rfengine::CompressionType::NoCompression);
        let compressed = encode(rfengine::CompressionType::Lz4Compression);
        assert!(compressed.data.len() < uncompressed.data.len());
        for block in &uncompressed.region_blocks {
            let start = block.compressed_offset as usize;
            let end = start + block.compressed_length as usize;
            assert_eq!(
                decode_segment(&uncompressed.data[start..end])
                    .unwrap()
                    .segment_id,
                0
            );
        }
        assert_eq!(
            regions
                .iter()
                .map(|(_, entries)| entries.len())
                .sum::<usize>(),
            4
        );

        for (encoded, compression_type) in [
            (uncompressed, rfengine::CompressionType::NoCompression),
            (compressed, rfengine::CompressionType::Lz4Compression),
        ] {
            let mut file = RaftEntrySegmentDataFile::new();
            file.id = 42;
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

            let mut shuffled_file = file.clone();
            let mut shuffled_blocks = std::mem::take(&mut shuffled_file.region_blocks).into_vec();
            shuffled_blocks.reverse();
            shuffled_file.region_blocks = shuffled_blocks.into();
            let shuffled_range = segment_data_file_range(&shuffled_file, &BTreeSet::from([1, 7]))
                .unwrap()
                .unwrap();
            assert_eq!(shuffled_range, envelope);
            assert_eq!(
                decode_segment_data_file(
                    &encoded.data,
                    &shuffled_file,
                    0,
                    &BTreeSet::from([1, 7]),
                )
                .unwrap()
                .entries
                .iter()
                .map(|entry| entry.region_id)
                .collect::<Vec<_>>(),
                vec![1, 7]
            );

            decode_segment_data_file(&encoded.data[1..], &file, 1, &BTreeSet::from([1, 3, 7]))
                .unwrap_err();
        }
    }
}
