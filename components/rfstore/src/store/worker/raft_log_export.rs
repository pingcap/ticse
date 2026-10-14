// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet},
    fmt::{Display, Formatter},
    io,
    ops::Range,
    sync::{Arc, Weak},
    time::Duration,
};

use bytes::Bytes;
use kvengine::dfs::{Dfs, FileType};
use pd_client::PdClient;
use protobuf::{Message, ProtobufEnum};
use raft_proto::eraftpb::{self, Entry};
use rfenginepb::{
    FileDependency, RaftEntryRecord, RaftEntrySegment, RaftEntrySegmentData,
    RaftEntrySegmentDataFile, RaftEntrySegmentRegionBlock,
};
use tikv_util::{
    box_err, error, info,
    worker::{Runnable, Scheduler},
};

pub use crate::store::export_state::ExportPrologue;
use crate::{
    RaftRouter, RaftStoreRouter, Result,
    store::{
        CasualMessage, StoreMsg,
        export_state::{Published, load_export_state},
        metrics::NATIVE_BR_RAFT_LOG_EXPORT_SEGMENT_PHYSICAL_BYTES,
        peer::get_preprocess_cmd,
        rlog,
    },
};

const RAFT_ENTRY_SEGMENT_VERSION: u32 = 1;
pub(crate) const RAFT_LOG_EXPORT_STATE_PREFIX: &[u8] = b"RLES\x01";
/// Object prefix for immutable committed Raft log segments.
pub const RAFT_ENTRY_SEGMENT_OBJECT_PREFIX: &str = "raft_log/segments/";
/// Object prefix for committed Raft log segment data files.
pub const RAFT_ENTRY_SEGMENT_DATA_OBJECT_PREFIX: &str = "raft_log/segment_data/";
const RETRY_INTERVAL: Duration = Duration::from_millis(100);

/// A durable upper bound for one Region. The exporter reads its starting index
/// from rfengine's joined export state when publication runs.
pub(crate) struct ExportRegion {
    pub region_id: u64,
    pub peer_id: u64,
    pub keyspace_id: u32,
    pub committed_index: u64,
}

/// One Store publication, carrying only identities and durable upper bounds.
pub(crate) struct RaftLogExportTask {
    pub regions: Vec<ExportRegion>,
    pub last_segment_id: u64,
    pub publication: Weak<()>,
}

impl Display for RaftLogExportTask {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "publish {} export regions", self.regions.len())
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
struct EncodedDataFile {
    data: Bytes,
    region_blocks: Vec<RaftEntrySegmentRegionBlock>,
}

fn append_segment_region_block(
    data: &mut Vec<u8>,
    region_blocks: &mut Vec<RaftEntrySegmentRegionBlock>,
    region_id: u64,
    records: Vec<RaftEntryRecord>,
    cluster_id: u64,
    compression_type: rfengine::CompressionType,
) {
    let mut block_segment = RaftEntrySegment::new();
    block_segment.version = RAFT_ENTRY_SEGMENT_VERSION;
    block_segment.cluster_id = cluster_id;
    block_segment.entries = records.into();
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

/// One Region's compressed entries, sharing the downloaded file's allocation.
/// Decoding is deferred until the Region's replay task consumes the block.
#[derive(Debug)]
pub struct RaftEntrySegmentBlock {
    pub region_id: u64,
    file_id: u64,
    cluster_id: u64,
    compression_type: u32,
    data: Bytes,
}

impl RaftEntrySegmentBlock {
    /// Decompresses and validates the block before reconstructing Raft entries.
    pub fn decode(self) -> Result<Vec<Entry>> {
        let segment = decompress_segment_block(&self.data, self.compression_type)
            .and_then(|data| decode_segment(&data))
            .map_err(|err| -> crate::Error {
                box_err!("invalid segment data file {}: {err}", self.file_id)
            })?;
        if segment.cluster_id != self.cluster_id
            || segment
                .entries
                .iter()
                .any(|entry| entry.region_id != self.region_id)
        {
            return Err(box_err!(
                "invalid segment data file {} contents for region {}",
                self.file_id,
                self.region_id
            ));
        }
        Ok(segment
            .entries
            .into_vec()
            .into_iter()
            .map(restore_entry)
            .collect())
    }
}

/// Selects compressed Region blocks without decompressing or copying their
/// bytes. Returned blocks follow file-offset order; unrequested blocks are
/// omitted.
pub fn segment_data_file_blocks(
    data: Bytes,
    file: &RaftEntrySegmentDataFile,
    range_start: u64,
    region_ids: &BTreeSet<u64>,
    cluster_id: u64,
) -> Result<Vec<RaftEntrySegmentBlock>> {
    let mut selected_blocks = file
        .region_blocks
        .iter()
        .filter(|block| region_ids.contains(&block.region_id))
        .collect::<Vec<_>>();
    selected_blocks.sort_unstable_by_key(|block| block.compressed_offset);

    let mut blocks = Vec::with_capacity(selected_blocks.len());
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
        blocks.push(RaftEntrySegmentBlock {
            region_id: block.region_id,
            file_id: file.id,
            cluster_id,
            compression_type: file.compression_type,
            data: data.slice(relative_start as usize..relative_end as usize),
        });
    }
    Ok(blocks)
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

fn dependencies_from_ingest_files(
    ingest_files: &kvenginepb::IngestFiles,
) -> impl Iterator<Item = (u32, u64)> + '_ {
    ingest_files
        .get_l0_creates()
        .iter()
        .map(|file| dependency(FileType::Sst, file.id))
        .chain(
            ingest_files
                .get_table_creates()
                .iter()
                .map(|file| dependency(FileType::Sst, file.id)),
        )
        .chain(
            ingest_files
                .get_blob_creates()
                .iter()
                .map(|file| dependency(FileType::Blob, file.id)),
        )
}

fn to_dependencies(
    dependencies: impl IntoIterator<Item = ((u32, u64), u64)>,
) -> Vec<FileDependency> {
    dependencies
        .into_iter()
        .map(|((file_type, file_id), index)| {
            let mut dependency = FileDependency::new();
            dependency.file_type = file_type;
            dependency.file_id = file_id;
            dependency.index = index;
            dependency
        })
        .collect()
}

// Ingest is encoded as an engine-meta ChangeSet. Replaying its ingest_files
// opens the referenced SST/blob objects, while replaying a txn-file command
// opens its chunks. Flush and compaction also use engine-meta ChangeSets, but
// their files are physical outputs rather than entry dependencies.
fn record_dependencies(entry: &Entry, dependencies: &mut BTreeMap<(u32, u64), u64>) -> Result<()> {
    // File references are PRE_PROCESS commands, which rfstore proposes and
    // preprocesses as plaintext. Ordinary encrypted entries need no parsing.
    let Some(command) = get_preprocess_cmd(entry) else {
        return Ok(());
    };
    let Some(custom) = rlog::get_custom_log(&command) else {
        return Ok(());
    };
    let mut record = |file| {
        let index = dependencies.entry(file).or_default();
        *index = (*index).max(entry.index);
    };
    if custom.is_txn_file_ref() {
        for id in custom.get_txn_file_ref()?.take_chunk_ids() {
            record(dependency(FileType::TxnChunk, id));
        }
    } else if rlog::is_engine_meta_log(custom.get_raw()) {
        let change_set = custom.get_change_set()?;
        for file in dependencies_from_ingest_files(change_set.get_ingest_files()) {
            record(file);
        }
    }
    Ok(())
}

pub(crate) type RaftLogExportScheduler = Scheduler<RaftLogExportTask>;

/// Encoded publication objects and the progress deltas they establish.
struct Publication {
    data_files: BTreeMap<u32, EncodedDataFile>,
    updates: Vec<(u64, u64, Published)>,
    object_ids: tokio::sync::OnceCell<PublishObjectIds>,
}

impl Publication {
    /// Fetch each Region's remaining durable range and encode its records and
    /// dependencies together. Entry data exists only for this publication.
    fn encode(
        resources: &RaftLogExportResources,
        router: &RaftRouter,
        mut regions: Vec<ExportRegion>,
    ) -> Self {
        regions.sort_by_key(|region| (region.keyspace_id, region.region_id));
        let mut data_files = BTreeMap::new();
        let mut updates = Vec::new();
        for keyspace in regions.chunk_by(|a, b| a.keyspace_id == b.keyspace_id) {
            let mut data = Vec::new();
            let mut region_blocks = Vec::new();
            for region in keyspace {
                let mut dependencies = BTreeMap::new();
                let records = fetch_entries(&resources.raft, region).and_then(|entries| {
                    entries
                        .iter()
                        .map(|entry| {
                            record_dependencies(entry, &mut dependencies)?;
                            Ok(record_entry(region.region_id, entry))
                        })
                        .collect::<Result<Vec<_>>>()
                });
                let records = match records {
                    Ok(records) => records,
                    Err(error) => {
                        router.send_casual_msg(
                            region.region_id,
                            CasualMessage::RaftLogExportFailed {
                                peer_id: region.peer_id,
                                error: Box::new(error),
                            },
                        );
                        continue;
                    }
                };
                if records.is_empty() {
                    continue;
                }
                updates.push((
                    region.region_id,
                    region.peer_id,
                    Published {
                        segment_id: 0,
                        exported_index: region.committed_index,
                        new_file_deps: to_dependencies(dependencies),
                    },
                ));
                append_segment_region_block(
                    &mut data,
                    &mut region_blocks,
                    region.region_id,
                    records,
                    resources.cluster_id,
                    resources.compression_type,
                );
            }
            if !region_blocks.is_empty() {
                data_files.insert(
                    keyspace[0].keyspace_id,
                    EncodedDataFile {
                        data: data.into(),
                        region_blocks,
                    },
                );
            }
        }
        Self {
            data_files,
            updates,
            object_ids: tokio::sync::OnceCell::new(),
        }
    }

    fn render_segment(
        &self,
        resources: &RaftLogExportResources,
        object_ids: &PublishObjectIds,
    ) -> RaftEntrySegment {
        let mut segment = RaftEntrySegment::new();
        segment.version = RAFT_ENTRY_SEGMENT_VERSION;
        segment.segment_id = object_ids.segment_id;
        segment.cluster_id = resources.cluster_id;
        for (keyspace_id, encoded) in &self.data_files {
            let mut data_file = RaftEntrySegmentDataFile::new();
            data_file.id = object_ids.data_file_ids[keyspace_id];
            data_file.compression_type = resources.compression_type.to();
            data_file.region_blocks = encoded.region_blocks.clone().into();
            let mut segment_data = RaftEntrySegmentData::new();
            segment_data.keyspace_id = *keyspace_id;
            segment_data.data_files.push(data_file);
            segment.segment_data.push(segment_data);
        }
        segment
    }

    fn publish_updates(self, router: &RaftRouter, segment_id: u64) {
        for (region_id, peer_id, mut update) in self.updates {
            update.segment_id = segment_id;
            router.send_casual_msg(
                region_id,
                CasualMessage::RaftLogExportState { peer_id, update },
            );
        }
    }

    fn report_error(&self, router: &RaftRouter, error: &crate::Error) {
        for &(region_id, peer_id, _) in &self.updates {
            router.send_casual_msg(
                region_id,
                CasualMessage::RaftLogExportFailed {
                    peer_id,
                    error: Box::new(crate::Error::ExportNotReady {
                        region_id,
                        peer_id,
                        message: error.to_string(),
                    }),
                },
            );
        }
    }
}

/// Reselect after concurrent progress made the previous prefix eligible for GC.
/// Snapshot restore and Peer destruction remain independent of this read.
fn fetch_entries(raft: &rfengine::RfEngine, region: &ExportRegion) -> Result<Vec<Entry>> {
    let mut previous_index = None;
    loop {
        let Some(state) = load_export_state(raft, region.peer_id) else {
            return Ok(Vec::new());
        };
        if state.exported_index >= region.committed_index {
            return Ok(Vec::new());
        }
        let index = state.exported_index;
        let mut entries = Vec::new();
        // TODO: Investigate rfengine's log-memory retention and offload model,
        // including cold-fetch latency and the read lock held across rlog I/O.
        match raft.fetch_raft_entries_to(
            region.peer_id,
            index + 1,
            region.committed_index + 1,
            None,
            &mut entries,
            None,
        ) {
            Ok(_) => return Ok(entries),
            Err(rfengine::Error::EntriesCompacted) if previous_index != Some(index) => {
                previous_index = Some(index);
            }
            Err(error) => return Err(error.into()),
        }
    }
}

#[derive(Clone)]
struct RaftLogExportResources {
    raft: rfengine::RfEngine,
    dfs: Arc<dyn Dfs>,
    pd: Arc<dyn PdClient>,
    cluster_id: u64,
    compression_type: rfengine::CompressionType,
}

struct PublishObjectIds {
    segment_id: u64,
    data_file_ids: BTreeMap<u32, u64>,
}

pub(crate) struct RaftLogExportRunner {
    resources: RaftLogExportResources,
    router: RaftRouter,
}

impl RaftLogExportRunner {
    pub(crate) fn new(
        raft: rfengine::RfEngine,
        dfs: Arc<dyn Dfs>,
        pd: Arc<dyn PdClient>,
        cluster_id: u64,
        compression_type: rfengine::CompressionType,
        router: RaftRouter,
    ) -> Self {
        Self {
            resources: RaftLogExportResources {
                raft,
                dfs,
                pd,
                cluster_id,
                compression_type,
            },
            router,
        }
    }

    fn publish(&self, regions: Vec<ExportRegion>, last_segment_id: u64, publication: Weak<()>) {
        let publication_data = Publication::encode(&self.resources, &self.router, regions);
        let resources = self.resources.clone();
        let router = self.router.clone();
        resources
            .dfs
            .get_runtime()
            .handle()
            .clone()
            .spawn(async move {
                while publication.strong_count() != 0 {
                    match publish_objects(&resources, &publication_data, last_segment_id).await {
                        Ok(segment_id) => {
                            publication_data.publish_updates(&router, segment_id);
                            router.send_store(StoreMsg::RaftLogExportPublished(segment_id));
                            return;
                        }
                        Err(error) => {
                            error!("raft log export upload failed"; "err" => ?error);
                            publication_data.report_error(&router, &error);
                            tokio::time::sleep(RETRY_INTERVAL).await;
                        }
                    }
                }
            });
    }
}

impl Runnable for RaftLogExportRunner {
    type Task = RaftLogExportTask;

    fn run(&mut self, task: RaftLogExportTask) {
        self.publish(task.regions, task.last_segment_id, task.publication);
    }

    fn shutdown(&mut self) {
        info!("raft log export worker stopped");
    }
}

async fn publish_objects(
    resources: &RaftLogExportResources,
    publication: &Publication,
    last_published_segment_id: u64,
) -> Result<u64> {
    if publication.data_files.is_empty() {
        return Ok(last_published_segment_id);
    }
    let object_ids = publication
        .object_ids
        .get_or_try_init(|| allocate_publish_object_ids(resources.pd.as_ref(), publication))
        .await?;
    for (keyspace_id, encoded) in &publication.data_files {
        let data_file_id = object_ids.data_file_ids[keyspace_id];
        publish_object(
            resources,
            data_file_id,
            FileType::RaftLogSegmentData,
            encoded.data.clone(),
        )
        .await?;
    }

    let mut segment = publication.render_segment(resources, object_ids);
    let segment_data = encode_segment(&mut segment);
    publish_object(
        resources,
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
    publication: &Publication,
) -> Result<PublishObjectIds> {
    let count = publication.data_files.len() as u32 + 1;
    let last_id = pd.batch_get_tso(count).await?.into_inner();
    let segment_id = last_id - u64::from(count - 1);
    let data_file_ids = publication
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
                    entries
                        .iter()
                        .map(|entry| record_entry(*region_id, entry))
                        .collect(),
                    7,
                    compression_type,
                );
            }
            EncodedDataFile {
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
            let mut blocks = segment_data_file_blocks(
                encoded.data.slice(range.start as usize..range.end as usize),
                &file,
                range.start,
                &requested,
                7,
            )
            .unwrap();
            assert_eq!(blocks.len(), 1);
            let block = blocks.pop().unwrap();
            assert_eq!(block.region_id, 3);
            assert_eq!(
                block.data.as_ptr(),
                encoded.data[range.start as usize..].as_ptr()
            );
            assert_eq!(block.decode().unwrap(), regions[1].1);

            // Corruption is detected only when the selected block is decoded.
            let mut corrupted = encoded.data.to_vec();
            corrupted[range.end as usize - 1] ^= 1;
            let mut blocks = segment_data_file_blocks(
                Bytes::from(corrupted).slice(range.start as usize..range.end as usize),
                &file,
                range.start,
                &requested,
                7,
            )
            .unwrap();
            blocks.pop().unwrap().decode().unwrap_err();

            // The worker validates both the cluster and the indexed Region.
            let mut blocks =
                segment_data_file_blocks(encoded.data.clone(), &file, 0, &requested, 8).unwrap();
            blocks.pop().unwrap().decode().unwrap_err();
            let mut mismatched_file = file.clone();
            mismatched_file.region_blocks[1].region_id = 5;
            let mut blocks = segment_data_file_blocks(
                encoded.data.clone(),
                &mismatched_file,
                0,
                &BTreeSet::from([5]),
                7,
            )
            .unwrap();
            blocks.pop().unwrap().decode().unwrap_err();

            let envelope = segment_data_file_range(&file, &BTreeSet::from([1, 7]))
                .unwrap()
                .unwrap();
            assert_eq!(envelope, 0..encoded.data.len() as u64);
            let blocks = segment_data_file_blocks(
                encoded.data.clone(),
                &file,
                0,
                &BTreeSet::from([1, 7]),
                7,
            )
            .unwrap();
            assert_eq!(
                blocks
                    .iter()
                    .map(|block| block.region_id)
                    .collect::<Vec<_>>(),
                [1, 7]
            );
            let entries = blocks
                .into_iter()
                .flat_map(|block| block.decode().unwrap())
                .collect::<Vec<_>>();
            assert_eq!(entries, [regions[0].1[0].clone(), regions[2].1[0].clone()]);

            let mut shuffled_file = file.clone();
            let mut shuffled_blocks = std::mem::take(&mut shuffled_file.region_blocks).into_vec();
            shuffled_blocks.reverse();
            shuffled_file.region_blocks = shuffled_blocks.into();
            let shuffled_range = segment_data_file_range(&shuffled_file, &BTreeSet::from([1, 7]))
                .unwrap()
                .unwrap();
            assert_eq!(shuffled_range, envelope);
            let blocks = segment_data_file_blocks(
                encoded.data.clone(),
                &shuffled_file,
                0,
                &BTreeSet::from([1, 7]),
                7,
            )
            .unwrap();
            assert_eq!(
                blocks
                    .iter()
                    .map(|block| block.region_id)
                    .collect::<Vec<_>>(),
                [1, 7]
            );

            segment_data_file_blocks(
                encoded.data.slice(1..),
                &file,
                1,
                &BTreeSet::from([1, 3, 7]),
                7,
            )
            .unwrap_err();
        }
    }
}
