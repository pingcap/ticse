// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::{BTreeSet, HashMap},
    convert::TryFrom,
    fmt::{Display, Formatter},
    sync::Arc,
    time::Duration,
};

use api_version::ApiV2;
use bytes::{Buf, Bytes};
use engine_traits::GetObjectOptions;
use futures::executor::block_on;
use kvengine::{
    ShardMeta,
    dfs::{Dfs, FileType, copy_object_within_storage},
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
    box_err, error, info,
    worker::{Runnable, RunnableWithTimer},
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
/// Object prefix for immutable files retained by committed-log export.
pub const RAFT_LOG_DEPENDENCY_OBJECT_PREFIX: &str = "raft_log/dependencies/";
const SEGMENT_TARGET_SIZE: usize = 8 * 1024 * 1024;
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

/// Returns the immutable archive key for an external file dependency.
pub fn dependency_archive_key(
    prefix: &str,
    cluster_id: u64,
    file_type: FileType,
    file_id: u64,
) -> String {
    let path = format!(
        "{RAFT_LOG_DEPENDENCY_OBJECT_PREFIX}{cluster_id:016x}/{file_type}/{file_id:016x}.{}",
        file_type.suffix()
    );
    let prefix = prefix.trim_end_matches('/');
    if prefix.is_empty() {
        path
    } else {
        format!("{prefix}/{path}")
    }
}

fn encode_segment(segment: &mut RaftEntrySegment) -> Result<Bytes> {
    segment.checksum = 0;
    let data = segment.write_to_bytes()?;
    segment.checksum = crc32c::crc32c(&data);
    Ok(segment.write_to_bytes()?.into())
}

/// Decodes a segment and validates both its checksum and format version.
pub fn decode_segment(data: &[u8]) -> Result<RaftEntrySegment> {
    let mut segment = RaftEntrySegment::new();
    segment.merge_from_bytes(data)?;
    let checksum = segment.checksum;
    segment.checksum = 0;
    if crc32c::crc32c(&segment.write_to_bytes()?) != checksum {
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

pub(crate) struct RaftLogExportRunner {
    raft: rfengine::RfEngine,
    kv: kvengine::Engine,
    dfs: Arc<dyn Dfs>,
    pd: Arc<dyn PdClient>,
    cluster_id: u64,
    pending: HashMap<u64, ExportAdvance>,
    baseline_cache: HashMap<u64, Vec<BaselineIdentity>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct BaselineIdentity {
    region_id: u64,
    epoch_version: u64,
    start_key: Vec<u8>,
    end_key: Vec<u8>,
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

impl From<&RaftLogBaseline> for BaselineIdentity {
    fn from(baseline: &RaftLogBaseline) -> Self {
        Self {
            region_id: baseline.region_id,
            epoch_version: baseline.epoch_version,
            start_key: baseline.start_key.clone(),
            end_key: baseline.end_key.clone(),
        }
    }
}

impl BaselineIdentity {
    fn matches(&self, region: &kvproto::metapb::Region) -> bool {
        self.region_id == region.id
            && self.epoch_version == region.get_region_epoch().version
            && self.start_key == region.start_key
            && self.end_key == region.end_key
    }
}

impl RaftLogExportRunner {
    pub(crate) fn new(
        raft: rfengine::RfEngine,
        kv: kvengine::Engine,
        dfs: Arc<dyn Dfs>,
        pd: Arc<dyn PdClient>,
        cluster_id: u64,
    ) -> Self {
        Self {
            raft,
            kv,
            dfs,
            pd,
            cluster_id,
            pending: HashMap::new(),
            baseline_cache: HashMap::new(),
        }
    }

    fn allocate_segment_id(&self) -> Result<u64> {
        Ok(block_on(self.pd.get_tso())?.into_inner())
    }

    fn read_segment(&self, segment_id: u64) -> Result<RaftEntrySegment> {
        let key = segment_key(&self.dfs.get_prefix(), self.cluster_id, segment_id);
        let data = self
            .dfs
            .get_runtime()
            .block_on(
                self.dfs
                    .get_object(key.clone(), key, GetObjectOptions::default()),
            )
            .map_err(|err| -> crate::Error { box_err!(err) })?;
        let segment = decode_segment(&data)?;
        if segment.cluster_id != self.cluster_id {
            return Err(box_err!(
                "raft entry segment cluster {} does not match {}",
                segment.cluster_id,
                self.cluster_id
            ));
        }
        Ok(segment)
    }

    fn publish_segment(&self, segment: &mut RaftEntrySegment) -> Result<()> {
        debug_assert_eq!(segment.cluster_id, self.cluster_id);
        let key = segment_key(&self.dfs.get_prefix(), self.cluster_id, segment.segment_id);
        let data = encode_segment(segment)?;
        self.dfs
            .get_runtime()
            .block_on(self.dfs.put_object(key.clone(), data, key))
            .map_err(|err| -> crate::Error { box_err!(err) })
    }

    fn archive_dependencies(&self, dependencies: &BTreeSet<(u32, u64)>) -> Result<()> {
        for &(file_type, file_id) in dependencies {
            let file_type = u8::try_from(file_type)
                .ok()
                .and_then(FileType::from_u8)
                .filter(|file_type| *file_type != FileType::RaftLogSegment)
                .ok_or_else(|| -> crate::Error {
                    box_err!("invalid committed-log dependency type {}", file_type)
                })?;
            let source = self.dfs.file_key(file_id, file_type);
            let target =
                dependency_archive_key(&self.dfs.get_prefix(), self.cluster_id, file_type, file_id);
            if self
                .dfs
                .get_runtime()
                .block_on(self.dfs.exist(target.clone(), target.clone()))
                .map_err(|err| -> crate::Error { box_err!(err) })?
            {
                continue;
            }
            self.dfs
                .get_runtime()
                .block_on(copy_object_within_storage(
                    self.dfs.as_ref(),
                    &source,
                    &target,
                ))
                .map_err(|err| -> crate::Error { box_err!(err) })?;
        }
        Ok(())
    }

    fn persist_state(&self, state: &RegionExportState, keyspace_id: u32) -> Result<()> {
        let mut wb = rfengine::WriteBatch::new();
        wb.set_state(
            state.peer_id,
            state.region_id,
            keyspace_id,
            rfengine::RAFT_LOG_EXPORT_STATE_KEY,
            &state.write_to_bytes()?,
        );
        self.raft.write(wb)?;
        Ok(())
    }

    fn baseline_matches(
        &mut self,
        state: &RegionExportState,
        region: &kvproto::metapb::Region,
    ) -> Result<bool> {
        if state.base_segment_id == 0 {
            return Ok(false);
        }
        if !self.baseline_cache.contains_key(&state.base_segment_id) {
            let segment = self.read_segment(state.base_segment_id)?;
            self.baseline_cache.insert(
                state.base_segment_id,
                segment
                    .baselines
                    .iter()
                    .map(BaselineIdentity::from)
                    .collect(),
            );
        }
        Ok(self.baseline_cache[&state.base_segment_id]
            .iter()
            .any(|baseline| baseline.matches(region)))
    }

    fn invalid_state(region_id: u64, peer_id: u64) -> RegionExportState {
        let mut state = RegionExportState::new();
        state.region_id = region_id;
        state.peer_id = peer_id;
        state
    }

    fn publish_baseline(
        &mut self,
        region: &kvproto::metapb::Region,
        peer_id: u64,
        shard_meta: &ShardMeta,
    ) -> Result<RegionExportState> {
        let mut term = shard_meta
            .get_property(TERM_KEY)
            .ok_or_else(|| -> crate::Error { box_err!("missing snapshot term") })?;
        let snapshot_data = encode_snap_data(region, &shard_meta.to_change_set());
        let baseline = baseline_from_snapshot(
            region.id,
            shard_meta.data_sequence,
            term.get_u64_le(),
            snapshot_data,
        )?;
        let dependencies = baseline_dependencies(&baseline.snapshot_data)?;
        let dependencies = dependencies
            .iter()
            .map(|dependency| (dependency.file_type, dependency.file_id))
            .collect::<BTreeSet<_>>();
        self.archive_dependencies(&dependencies)?;
        let segment_id = self.allocate_segment_id()?;
        let mut segment = RaftEntrySegment::new();
        segment.version = RAFT_ENTRY_SEGMENT_VERSION;
        segment.segment_id = segment_id;
        segment.cluster_id = self.cluster_id;
        segment.baselines.push(baseline);
        self.publish_segment(&mut segment)?;
        self.baseline_cache.insert(
            segment_id,
            segment
                .baselines
                .iter()
                .map(BaselineIdentity::from)
                .collect(),
        );

        let mut state = RegionExportState::new();
        state.region_id = region.id;
        state.peer_id = peer_id;
        state.base_segment_id = segment_id;
        state.end_segment_id = segment_id;
        state.exported_index = shard_meta.data_sequence;
        state.epoch_version = region.get_region_epoch().version;
        state.start_key = region.start_key.clone();
        state.end_key = region.end_key.clone();
        state.dependency_objects = to_dependencies(dependencies).into();
        Ok(state)
    }

    fn publish_entries(
        &self,
        state: &mut RegionExportState,
        entries: &[Entry],
        tag: PeerTag,
        encryption_state: &mut cloud_encryption::EncryptionState,
    ) -> Result<()> {
        let mut dependencies = state
            .dependency_objects
            .iter()
            .map(|dependency| (dependency.file_type, dependency.file_id))
            .collect::<BTreeSet<_>>();
        let mut decryption_buf = Vec::new();
        let mut new_dependencies = BTreeSet::new();
        let segment_id = self.allocate_segment_id()?;
        let mut segment = RaftEntrySegment::new();
        segment.version = RAFT_ENTRY_SEGMENT_VERSION;
        segment.segment_id = segment_id;
        segment.cluster_id = self.cluster_id;
        for entry in entries {
            for dependency in entry_dependencies(tag, entry, encryption_state, &mut decryption_buf)?
            {
                let dependency = (dependency.file_type, dependency.file_id);
                if dependencies.insert(dependency) {
                    new_dependencies.insert(dependency);
                }
            }
            segment.entries.push(record_entry(state.region_id, entry));
        }
        self.archive_dependencies(&new_dependencies)?;
        self.publish_segment(&mut segment)?;
        state.end_segment_id = segment_id;
        state.exported_index = entries.last().unwrap().index;
        state.dependency_objects = to_dependencies(dependencies).into();
        Ok(())
    }

    fn try_export(&mut self, advance: ExportAdvance) -> Result<bool> {
        let Some(region_state) = load_last_peer_state(&self.raft, advance.peer_id) else {
            return Ok(false);
        };
        if region_state.state == PeerState::Tombstone
            || region_state.get_region().id != advance.region_id
        {
            return Ok(true);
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
        let mut state = load_export_state(&self.raft, advance.peer_id)?.unwrap_or_default();
        if state.base_segment_id != 0
            && (!export_state_matches_region(&state, region)
                || !self.baseline_matches(&state, region)?)
        {
            // Invalidate an old epoch before waiting for its replacement. Backup readers
            // must never observe a stale range while the new epoch is waiting for its
            // initial-flush baseline.
            state = Self::invalid_state(region.id, advance.peer_id);
            self.persist_state(&state, keyspace_id)?;
        }
        let Some(shard) = self.kv.get_shard(region.id) else {
            return Ok(false);
        };
        if !shard.get_initial_flushed() {
            return Ok(false);
        }
        let Some(shard_meta) =
            load_engine_meta(&self.raft, self.raft.get_engine_id(), advance.peer_id)
        else {
            return Ok(false);
        };
        let raw_start_key = util::raw_start_key(region);
        let raw_end_key = util::raw_end_key(region);
        if shard_meta.id != region.id
            || shard_meta.ver != region.get_region_epoch().version
            || shard_meta.parent.is_some()
            || shard_meta.range.outer_start.as_ref() != raw_start_key.as_slice()
            || shard_meta.range.outer_end.as_ref() != raw_end_key.as_slice()
        {
            return Ok(false);
        }
        // RfEngine applies a write batch to memory before its I/O worker persists the
        // batch. The export worker can therefore observe a newer in-memory ShardMeta
        // while handling an older durable notification. Never publish that future
        // boundary as a durable baseline.
        if shard_meta.seq > advance.durable_commit_index
            || shard_meta.data_sequence > advance.durable_commit_index
        {
            return Ok(false);
        }
        if state.base_segment_id == 0 {
            state = self.publish_baseline(region, advance.peer_id, &shard_meta)?;
            self.persist_state(&state, keyspace_id)?;
        }
        if state.exported_index >= advance.durable_commit_index {
            return Ok(true);
        }

        let mut entries = Vec::new();
        self.raft.fetch_raft_entries_to(
            advance.peer_id,
            state.exported_index + 1,
            advance.durable_commit_index + 1,
            Some(SEGMENT_TARGET_SIZE),
            &mut entries,
            None,
        )?;
        if entries.is_empty() || entries[0].index != state.exported_index + 1 {
            return Ok(false);
        }
        let tag = PeerTag::new(
            self.raft.get_engine_id(),
            RegionIdVer::new(region.id, region.get_region_epoch().version),
        );
        let mut encryption_state = shard.get_encryption_state();
        self.publish_entries(&mut state, &entries, tag, &mut encryption_state)?;
        self.persist_state(&state, keyspace_id)?;
        Ok(state.exported_index >= advance.durable_commit_index)
    }

    fn drain_pending(&mut self) {
        let pending = self.pending.values().copied().collect::<Vec<_>>();
        for advance in pending {
            match self.try_export(advance) {
                Ok(true) => {
                    self.pending.remove(&advance.region_id);
                }
                Ok(false) => {}
                Err(err) => error!("raft log export failed";
                    "region_id" => advance.region_id,
                    "peer_id" => advance.peer_id,
                    "target_index" => advance.durable_commit_index,
                    "err" => ?err),
            }
        }
    }
}

impl Runnable for RaftLogExportRunner {
    type Task = ExportAdvance;

    fn run(&mut self, advance: ExportAdvance) {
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
        self.drain_pending();
    }

    fn shutdown(&mut self) {
        info!("raft log export worker stopped"; "pending_regions" => self.pending.len());
    }
}

impl RunnableWithTimer for RaftLogExportRunner {
    fn on_timeout(&mut self) {
        self.drain_pending();
    }

    fn get_interval(&self) -> Duration {
        RETRY_INTERVAL
    }
}

#[cfg(test)]
mod tests {
    use kvproto::metapb::{Region, RegionEpoch};

    use super::*;
    use crate::store::peer_storage::encode_snap_data;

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
}
