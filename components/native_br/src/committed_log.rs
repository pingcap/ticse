// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    convert::TryFrom,
    fs,
    path::{Path, PathBuf},
    sync::Arc,
};

use api_version::ApiV2;
use bytes::{Buf, Bytes};
use cloud_encryption::MasterKey;
use collections::HashMap as TiKvHashMap;
use engine_traits::GetObjectOptions;
use futures::{StreamExt, stream};
use kvengine::{
    ShardMeta,
    dfs::{Dfs, FileType, copy_object_within_storage},
};
use kvproto::metapb;
use pd_client::{PdClient, pd_control::PdControl};
use protobuf::Message;
use raft::eraftpb;
use rfenginepb::{
    ClusterBackupMeta, FileDependency, RaftEntryRecord, RaftEntrySegment, RaftLogBackupMeta,
    RaftLogBaseline, RegionBackupMeta, RegionExportState,
};
use rfstore::store::{
    TERM_KEY,
    peer_storage::decode_snap_data,
    worker::raft_log_export::{
        decode_segment, dependency_archive_key, restore_entry, segment_key, segment_object_prefix,
    },
    write_synthetic_recovery_peer,
};
use tempfile::Builder as TempDirBuilder;
use tokio::runtime::Runtime;
use txn_types::Key;

use crate::{
    backup::backup_file_full_path,
    error::{Error, Result},
    limiter::ThroughputLimiter,
    restore::RestoreConfig,
    restore_keyspace::{
        BackupCluster, BackupClusterOptions, ObjectCache, ReportRestoreStepTrait, RestoreStep,
        RestoredKeyspace, load_norm_backup_meta, resolve_flush_and_restore_cluster,
    },
};

const SEGMENT_READ_CONCURRENCY: usize = 32;
/// Store ID used by the temporary rfengine built for committed-log restore.
pub const COMMITTED_LOG_RESTORE_STORE_ID: u64 = 1;

#[derive(Clone)]
struct RegionCandidate {
    meta: RegionBackupMeta,
    dependencies: Vec<FileDependency>,
}

impl RegionCandidate {
    fn from_export(state: &RegionExportState, baseline: &RaftLogBaseline) -> Option<Self> {
        if baseline.region_id != state.region_id
            || baseline.epoch_version != state.epoch_version
            || baseline.start_key != state.start_key
            || baseline.end_key != state.end_key
            || baseline.index > state.exported_index
            || state.end_segment_id < state.base_segment_id
        {
            return None;
        }
        let mut meta = RegionBackupMeta::new();
        meta.region_id = baseline.region_id;
        meta.epoch_version = baseline.epoch_version;
        meta.start_key = baseline.start_key.clone();
        meta.end_key = baseline.end_key.clone();
        meta.base_segment_id = state.base_segment_id;
        meta.end_segment_id = state.end_segment_id;
        meta.exported_index = state.exported_index;
        Some(Self {
            meta,
            dependencies: state.dependency_objects.to_vec(),
        })
    }
}

fn select_region_tree(
    mut candidates: Vec<RegionCandidate>,
    keyspace_start: &[u8],
    keyspace_end: &[u8],
) -> Option<Vec<RegionCandidate>> {
    candidates.retain(|candidate| {
        candidate.meta.start_key.as_slice() >= keyspace_start
            && candidate.meta.end_key.as_slice() <= keyspace_end
            && candidate.meta.start_key < candidate.meta.end_key
    });
    candidates.sort_by(|left, right| {
        right
            .meta
            .exported_index
            .cmp(&left.meta.exported_index)
            .then_with(|| right.meta.base_segment_id.cmp(&left.meta.base_segment_id))
            .then_with(|| left.meta.region_id.cmp(&right.meta.region_id))
    });

    let mut by_start = BTreeMap::<Vec<u8>, Vec<RegionCandidate>>::new();
    for candidate in candidates {
        by_start
            .entry(candidate.meta.start_key.clone())
            .or_default()
            .push(candidate);
    }

    fn visit(
        current: &[u8],
        end: &[u8],
        by_start: &BTreeMap<Vec<u8>, Vec<RegionCandidate>>,
        used_regions: &mut HashSet<u64>,
        path: &mut Vec<RegionCandidate>,
    ) -> bool {
        if current == end {
            return true;
        }
        let Some(edges) = by_start.get(current) else {
            return false;
        };
        for candidate in edges {
            if candidate.meta.end_key.as_slice() > end
                || !used_regions.insert(candidate.meta.region_id)
            {
                continue;
            }
            path.push(candidate.clone());
            if visit(&candidate.meta.end_key, end, by_start, used_regions, path) {
                return true;
            }
            path.pop();
            used_regions.remove(&candidate.meta.region_id);
        }
        false
    }

    let mut path = Vec::new();
    let mut used_regions = HashSet::new();
    visit(
        keyspace_start,
        keyspace_end,
        &by_start,
        &mut used_regions,
        &mut path,
    )
    .then_some(path)
}

async fn read_segment(dfs: &dyn Dfs, cluster_id: u64, segment_id: u64) -> Result<RaftEntrySegment> {
    let key = segment_key(&dfs.get_prefix(), cluster_id, segment_id);
    let data = dfs
        .get_object(key.clone(), key, GetObjectOptions::default())
        .await?;
    let segment = decode_segment(&data).map_err(|err| Error::BackupError(err.to_string()))?;
    if segment.cluster_id != cluster_id {
        return Err(committed_log_error(format!(
            "segment {} belongs to cluster {}, expected {}",
            segment_id, segment.cluster_id, cluster_id
        )));
    }
    Ok(segment)
}

fn dependency_file_type(dependency: &FileDependency) -> Result<FileType> {
    u8::try_from(dependency.file_type)
        .ok()
        .and_then(FileType::from_u8)
        .filter(|file_type| *file_type != FileType::RaftLogSegment)
        .ok_or_else(|| {
            committed_log_error(format!(
                "invalid dependency type {} for file {}",
                dependency.file_type, dependency.file_id
            ))
        })
}

fn committed_log_error(message: impl Into<String>) -> Error {
    Error::BackupError(format!("committed raft log archive: {}", message.into()))
}

fn keyspace_region_range(keyspace_id: u32) -> (Vec<u8>, Vec<u8>) {
    let (start_key, end_key) = ApiV2::get_keyspace_range_by_id(keyspace_id);
    let encode_bound = |key: &[u8]| {
        Key::from_raw_maybe_unbounded(key)
            .map(Key::into_encoded)
            .unwrap_or_default()
    };
    (encode_bound(&start_key), encode_bound(&end_key))
}

fn decode_region_bound(key: &[u8]) -> Result<Vec<u8>> {
    Key::from_encoded_slice(key)
        .into_raw()
        .map_err(|err| committed_log_error(format!("invalid encoded region boundary: {err}")))
}

fn validate_region_tree(meta: &RaftLogBackupMeta, keyspace_id: u32) -> Result<()> {
    if meta.keyspace_id != keyspace_id {
        return Err(committed_log_error(format!(
            "manifest keyspace {} does not match requested keyspace {keyspace_id}",
            meta.keyspace_id
        )));
    }
    let (keyspace_start, keyspace_end) = keyspace_region_range(keyspace_id);
    let mut regions = meta.regions.iter().collect::<Vec<_>>();
    regions.sort_by(|left, right| {
        left.start_key
            .cmp(&right.start_key)
            .then_with(|| left.end_key.cmp(&right.end_key))
            .then_with(|| left.region_id.cmp(&right.region_id))
    });
    if regions.is_empty() {
        return Err(committed_log_error("manifest has no regions"));
    }

    let mut seen_regions = HashSet::with_capacity(regions.len());
    let mut expected_start = keyspace_start.as_slice();
    for region in regions {
        if region.region_id == 0 || !seen_regions.insert(region.region_id) {
            return Err(committed_log_error(format!(
                "invalid or duplicate region {}",
                region.region_id
            )));
        }
        if region.base_segment_id == 0 {
            return Err(committed_log_error(format!(
                "region {} has no baseline segment",
                region.region_id
            )));
        }
        if region.end_segment_id < region.base_segment_id {
            return Err(committed_log_error(format!(
                "region {} has an invalid segment range {}..{}",
                region.region_id, region.base_segment_id, region.end_segment_id
            )));
        }
        if region.start_key.as_slice() != expected_start || region.start_key >= region.end_key {
            return Err(committed_log_error(format!(
                "region {} does not continue the keyspace region tree",
                region.region_id
            )));
        }
        expected_start = &region.end_key;
    }
    if expected_start != keyspace_end.as_slice() {
        return Err(committed_log_error(format!(
            "region tree does not completely cover keyspace {keyspace_id}"
        )));
    }
    Ok(())
}

/// Validates that a committed-log manifest belongs to the normal backup and
/// contains one exact, gap-free region tree for `keyspace_id`.
pub fn validate_raft_log_backup_meta(
    meta: &RaftLogBackupMeta,
    cluster_meta: &ClusterBackupMeta,
    keyspace_id: u32,
) -> Result<()> {
    if meta.cluster_id == 0 || meta.cluster_id != cluster_meta.cluster_id {
        return Err(committed_log_error(format!(
            "manifest cluster {} does not match backup cluster {}",
            meta.cluster_id, cluster_meta.cluster_id
        )));
    }
    if meta.backup_ts != cluster_meta.backup_ts {
        return Err(committed_log_error(format!(
            "manifest backup timestamp {} does not match normal backup timestamp {}",
            meta.backup_ts, cluster_meta.backup_ts
        )));
    }
    validate_region_tree(meta, keyspace_id)
}

struct ReplayRegion {
    target: RegionBackupMeta,
    peer_id: u64,
    region: Option<metapb::Region>,
    meta: Option<ShardMeta>,
    next_index: u64,
    last_term: u64,
    complete: bool,
}

impl ReplayRegion {
    fn new(target: RegionBackupMeta) -> Self {
        Self {
            peer_id: target.region_id,
            target,
            region: None,
            meta: None,
            next_index: 0,
            last_term: 0,
            complete: false,
        }
    }

    fn load_baseline(&mut self, baseline: &RaftLogBaseline) -> Result<()> {
        if self.region.is_some() {
            return Err(committed_log_error(format!(
                "region {} has multiple baselines in segment {}",
                self.target.region_id, self.target.base_segment_id
            )));
        }
        if baseline.region_id != self.target.region_id
            || baseline.epoch_version != self.target.epoch_version
            || baseline.start_key != self.target.start_key
            || baseline.end_key != self.target.end_key
        {
            return Err(committed_log_error(format!(
                "region {} baseline identity does not match its manifest entry",
                self.target.region_id
            )));
        }
        if baseline.index > self.target.exported_index {
            return Err(committed_log_error(format!(
                "region {} baseline index {} is newer than exported index {}",
                self.target.region_id, baseline.index, self.target.exported_index
            )));
        }

        let (mut region, change_set) = decode_snap_data(&baseline.snapshot_data)
            .map_err(|err| committed_log_error(format!("invalid baseline snapshot: {err}")))?;
        if !change_set.has_snapshot() {
            return Err(committed_log_error(format!(
                "region {} baseline has no snapshot change set",
                self.target.region_id
            )));
        }
        if region.id != baseline.region_id
            || region.get_region_epoch().version != baseline.epoch_version
            || region.start_key != baseline.start_key
            || region.end_key != baseline.end_key
        {
            return Err(committed_log_error(format!(
                "region {} snapshot identity does not match its baseline",
                self.target.region_id
            )));
        }

        let mut meta = ShardMeta::new(COMMITTED_LOG_RESTORE_STORE_ID, &change_set);
        let raw_start_key = decode_region_bound(&baseline.start_key)?;
        let raw_end_key = decode_region_bound(&baseline.end_key)?;
        if meta.id != baseline.region_id
            || meta.ver != baseline.epoch_version
            || meta.range.outer_start.as_ref() != raw_start_key.as_slice()
            || meta.range.outer_end.as_ref() != raw_end_key.as_slice()
            || meta.data_sequence != baseline.index
        {
            return Err(committed_log_error(format!(
                "region {} shard metadata does not match its baseline",
                self.target.region_id
            )));
        }
        let mut term = meta.get_property(TERM_KEY).ok_or_else(|| {
            committed_log_error(format!(
                "region {} baseline is missing its Raft term",
                self.target.region_id
            ))
        })?;
        if term.remaining() < std::mem::size_of::<u64>() || term.get_u64_le() != baseline.term {
            return Err(committed_log_error(format!(
                "region {} baseline term does not match its shard metadata",
                self.target.region_id
            )));
        }

        // The exporter waits for an initial-flushed shard and archives its complete
        // current snapshot. Its lineage parent is only needed to reconstruct an
        // unflushed child in the source engine. Keeping that parent in the synthetic
        // engine would make recovery look for historical epoch state that is outside
        // this region's self-contained baseline.
        meta.parent = None;

        let mut peer = metapb::Peer::default();
        peer.id = self.peer_id;
        peer.store_id = COMMITTED_LOG_RESTORE_STORE_ID;
        region.peers = vec![peer].into();
        self.next_index = baseline.index.saturating_add(1);
        self.last_term = baseline.term;
        self.complete = baseline.index == self.target.exported_index;
        self.region = Some(region);
        self.meta = Some(meta);
        Ok(())
    }

    fn compare_duplicate(
        &self,
        engine: &rfengine::RfEngine,
        record: &RaftEntryRecord,
        current_entries: &HashMap<(u64, u64), eraftpb::Entry>,
    ) -> Result<()> {
        let archived = restore_entry(record)
            .map_err(|err| committed_log_error(format!("invalid Raft entry: {err}")))?;
        let existing = current_entries
            .get(&(record.region_id, record.index))
            .cloned()
            .or_else(|| engine.get_raft_entry(self.peer_id, record.index))
            .ok_or_else(|| {
                committed_log_error(format!(
                    "region {} duplicate index {} has no earlier entry",
                    record.region_id, record.index
                ))
            })?;
        if existing != archived {
            return Err(committed_log_error(format!(
                "region {} has conflicting entries at index {}",
                record.region_id, record.index
            )));
        }
        Ok(())
    }
}

struct SegmentReplay {
    regions: HashMap<u64, ReplayRegion>,
    baseline_regions: HashMap<u64, Vec<u64>>,
    remaining: usize,
}

impl SegmentReplay {
    fn new(meta: &RaftLogBackupMeta) -> Self {
        let regions = meta
            .regions
            .iter()
            .cloned()
            .map(|region| (region.region_id, ReplayRegion::new(region)))
            .collect::<HashMap<_, _>>();
        let mut baseline_regions = HashMap::<u64, Vec<u64>>::new();
        for region in meta.regions.iter() {
            baseline_regions
                .entry(region.base_segment_id)
                .or_default()
                .push(region.region_id);
        }
        let remaining = regions.len();
        Self {
            regions,
            baseline_regions,
            remaining,
        }
    }

    fn replay_segment(
        &mut self,
        engine: &rfengine::RfEngine,
        segment: &RaftEntrySegment,
    ) -> Result<()> {
        for baseline in &segment.baselines {
            let Some(region) = self.regions.get_mut(&baseline.region_id) else {
                continue;
            };
            if region.target.base_segment_id != segment.segment_id {
                continue;
            }
            let was_complete = region.complete;
            region.load_baseline(baseline)?;
            if !was_complete && region.complete {
                self.remaining -= 1;
            }
        }

        for region_id in self
            .baseline_regions
            .get(&segment.segment_id)
            .into_iter()
            .flatten()
        {
            let region = &self.regions[region_id];
            if region.region.is_none() {
                return Err(committed_log_error(format!(
                    "segment {} is missing the baseline for region {}",
                    segment.segment_id, region.target.region_id
                )));
            }
        }

        let mut wb = rfengine::WriteBatch::new();
        let mut current_entries = HashMap::new();
        for record in &segment.entries {
            let Some(region) = self.regions.get_mut(&record.region_id) else {
                continue;
            };
            if segment.segment_id < region.target.base_segment_id
                || segment.segment_id > region.target.end_segment_id
            {
                continue;
            }
            let Some(meta) = region.meta.as_ref() else {
                return Err(committed_log_error(format!(
                    "region {} entry appears before its baseline",
                    record.region_id
                )));
            };
            if record.index <= meta.data_sequence || record.index > region.target.exported_index {
                continue;
            }
            if record.index < region.next_index {
                region.compare_duplicate(engine, record, &current_entries)?;
                continue;
            }
            if record.index != region.next_index {
                return Err(committed_log_error(format!(
                    "region {} Raft log has a gap before index {} (expected {})",
                    record.region_id, record.index, region.next_index
                )));
            }

            let entry = restore_entry(record)
                .map_err(|err| committed_log_error(format!("invalid Raft entry: {err}")))?;
            wb.append_raft_log(
                region.peer_id,
                region.target.region_id,
                meta.range.keyspace_id,
                &entry,
            );
            current_entries.insert((record.region_id, record.index), entry);
            region.next_index = region.next_index.saturating_add(1);
            region.last_term = record.term;
            if !region.complete && record.index == region.target.exported_index {
                region.complete = true;
                self.remaining -= 1;
            }
        }
        if !wb.is_empty() {
            engine.write(wb)?;
        }
        Ok(())
    }

    fn finish(self, engine: &rfengine::RfEngine) -> Result<()> {
        if self.remaining != 0 {
            let incomplete = self
                .regions
                .values()
                .filter(|region| !region.complete)
                .map(|region| {
                    format!(
                        "{}:{}-{}",
                        region.target.region_id, region.next_index, region.target.exported_index
                    )
                })
                .collect::<Vec<_>>();
            return Err(committed_log_error(format!(
                "segments ended before all exported indexes were reached: {}",
                incomplete.join(", ")
            )));
        }

        for replayed in self.regions.into_values() {
            let region = replayed.region.as_ref().ok_or_else(|| {
                committed_log_error(format!(
                    "region {} baseline was not loaded",
                    replayed.target.region_id
                ))
            })?;
            let meta = replayed.meta.as_ref().unwrap();
            let mut wb = rfengine::WriteBatch::new();
            write_synthetic_recovery_peer(
                &mut wb,
                replayed.peer_id,
                region,
                meta,
                replayed.target.exported_index,
                replayed.last_term,
            );
            engine.write(wb)?;
        }
        Ok(())
    }
}

fn segment_id_from_object_key(key: &str) -> Result<u64> {
    let name = key
        .rsplit('/')
        .next()
        .and_then(|name| name.strip_suffix(&format!(".{}", FileType::RaftLogSegment.suffix())))
        .ok_or_else(|| committed_log_error(format!("invalid segment object key {key}")))?;
    if name.len() != 16 {
        return Err(committed_log_error(format!(
            "invalid segment object key {key}"
        )));
    }
    u64::from_str_radix(name, 16)
        .map_err(|_| committed_log_error(format!("invalid segment object key {key}")))
}

fn replay_listed_segments(
    dfs: &dyn Dfs,
    engine: &rfengine::RfEngine,
    meta: &RaftLogBackupMeta,
) -> Result<()> {
    let minimum_segment_id = meta
        .regions
        .iter()
        .map(|region| region.base_segment_id)
        .min()
        .ok_or_else(|| committed_log_error("manifest has no regions"))?;
    let maximum_segment_id = meta
        .regions
        .iter()
        .map(|region| region.end_segment_id)
        .max()
        .unwrap();
    let mut required_end_segments = meta
        .regions
        .iter()
        .map(|region| region.end_segment_id)
        .collect::<HashSet<_>>();
    let mut replay = SegmentReplay::new(meta);
    let segment_prefix = segment_object_prefix(meta.cluster_id);
    let mut start_after = format!(
        "{:016x}.{}",
        minimum_segment_id - 1,
        FileType::RaftLogSegment.suffix()
    );
    let mut previous_segment_id = 0;

    loop {
        let (mut objects, next_start_after) = dfs
            .list_objects(&start_after, Some(&segment_prefix), None)
            .map_err(|err| committed_log_error(format!("failed to list segments: {err}")))?;
        objects.sort_by(|left, right| left.key.cmp(&right.key));
        for object in objects {
            let segment_id = segment_id_from_object_key(&object.key)?;
            if segment_id < minimum_segment_id {
                continue;
            }
            if segment_id > maximum_segment_id {
                break;
            }
            if segment_id <= previous_segment_id {
                return Err(committed_log_error(format!(
                    "segment {} is not ordered after {}",
                    segment_id, previous_segment_id
                )));
            }
            let data = dfs.get_runtime().block_on(dfs.get_object(
                object.key.clone(),
                object.key.clone(),
                GetObjectOptions::default(),
            ))?;
            let segment = decode_segment(&data)
                .map_err(|err| committed_log_error(format!("invalid segment: {err}")))?;
            if segment.segment_id != segment_id {
                return Err(committed_log_error(format!(
                    "segment object {} contains segment {}",
                    segment_id, segment.segment_id
                )));
            }
            if segment.cluster_id != meta.cluster_id {
                return Err(committed_log_error(format!(
                    "segment {} belongs to cluster {}, expected {}",
                    segment_id, segment.cluster_id, meta.cluster_id
                )));
            }
            replay.replay_segment(engine, &segment)?;
            required_end_segments.remove(&segment_id);
            previous_segment_id = segment_id;
            if segment_id == maximum_segment_id {
                if !required_end_segments.is_empty() {
                    return Err(committed_log_error(format!(
                        "selected end segments are missing: {:?}",
                        required_end_segments
                    )));
                }
                return replay.finish(engine);
            }
        }
        let Some(next) = next_start_after else {
            if !required_end_segments.is_empty() {
                return Err(committed_log_error(format!(
                    "selected end segments are missing: {:?}",
                    required_end_segments
                )));
            }
            return replay.finish(engine);
        };
        start_after = next;
    }
}

/// Streams the immutable segments selected by `meta` into a temporary
/// rfengine. At most one segment and its write batch are retained in memory.
pub fn materialize_raft_log_engine(
    dfs: &dyn Dfs,
    meta: &RaftLogBackupMeta,
    engine_path: &Path,
) -> Result<rfengine::RfEngine> {
    validate_region_tree(meta, meta.keyspace_id)?;
    fs::create_dir_all(engine_path).map_err(|err| Error::Other(Box::new(err)))?;
    let engine = rfengine::RfEngine::open(
        engine_path,
        &rfengine::RfEngineConfig::default(),
        Some(engine_path),
        None,
    )?;
    engine.set_engine_id(COMMITTED_LOG_RESTORE_STORE_ID);
    replay_listed_segments(dfs, &engine, meta)?;
    Ok(engine)
}

async fn validate_archived_dependencies(
    dfs: &dyn Dfs,
    cluster_id: u64,
    dependencies: &[FileDependency],
) -> Result<()> {
    let checks = stream::iter(dependencies.iter().map(|dependency| async move {
        let file_type = dependency_file_type(dependency)?;
        let key =
            dependency_archive_key(&dfs.get_prefix(), cluster_id, file_type, dependency.file_id);
        if !dfs.exist(key.clone(), key).await? {
            return Err(committed_log_error(format!(
                "archived dependency {}:{} is missing",
                dependency.file_type, dependency.file_id
            )));
        }
        Ok::<(), Error>(())
    }))
    .buffer_unordered(SEGMENT_READ_CONCURRENCY)
    .collect::<Vec<_>>()
    .await;
    for check in checks {
        check?;
    }
    Ok(())
}

async fn restore_archived_dependencies(
    dfs: &dyn Dfs,
    cluster_id: u64,
    dependencies: &[FileDependency],
) -> Result<()> {
    let copies = stream::iter(dependencies.iter().map(|dependency| async move {
        let file_type = dependency_file_type(dependency)?;
        let source =
            dependency_archive_key(&dfs.get_prefix(), cluster_id, file_type, dependency.file_id);
        let target = dfs.file_key(dependency.file_id, file_type);
        copy_object_within_storage(dfs, &source, &target).await?;
        Ok::<(), Error>(())
    }))
    .buffer_unordered(SEGMENT_READ_CONCURRENCY)
    .collect::<Vec<_>>()
    .await;
    for copy in copies {
        copy?;
    }
    Ok(())
}

/// Builds a keyspace archive manifest from the durable candidates returned by
/// store backup RPCs.
///
/// The selected regions form one exact, gap-free path across the keyspace. A
/// transiently incomplete split or merge therefore fails the build and can be
/// retried without publishing partial metadata.
pub async fn build_raft_log_backup_meta(
    dfs: &dyn Dfs,
    cluster_meta: &ClusterBackupMeta,
    keyspace_id: u32,
) -> Result<RaftLogBackupMeta> {
    let exports = cluster_meta
        .stores
        .iter()
        .flat_map(|store| store.region_exports.iter().cloned())
        .filter(|state| state.base_segment_id != 0)
        .collect::<Vec<_>>();

    let segment_ids = exports
        .iter()
        .map(|state| state.base_segment_id)
        .collect::<BTreeSet<_>>();
    let loaded = stream::iter(segment_ids.into_iter().map(|segment_id| async move {
        read_segment(dfs, cluster_meta.cluster_id, segment_id)
            .await
            .map(|segment| (segment_id, segment))
    }))
    .buffer_unordered(SEGMENT_READ_CONCURRENCY)
    .collect::<Vec<_>>()
    .await;
    let mut segments = HashMap::with_capacity(loaded.len());
    for segment in loaded {
        let (segment_id, segment) = segment?;
        segments.insert(segment_id, segment);
    }

    let mut candidates = Vec::new();
    for state in exports {
        let segment = &segments[&state.base_segment_id];
        candidates.extend(
            segment
                .baselines
                .iter()
                .filter_map(|baseline| RegionCandidate::from_export(&state, baseline)),
        );
    }

    let (keyspace_start, keyspace_end) = keyspace_region_range(keyspace_id);
    let selected =
        select_region_tree(candidates, &keyspace_start, &keyspace_end).ok_or_else(|| {
            Error::BackupError(format!(
                "committed raft log candidates do not completely cover keyspace {keyspace_id}"
            ))
        })?;

    let mut dependencies = BTreeSet::new();
    let mut meta = RaftLogBackupMeta::new();
    meta.cluster_id = cluster_meta.cluster_id;
    meta.keyspace_id = keyspace_id;
    meta.backup_ts = cluster_meta.backup_ts;
    for mut candidate in selected {
        dependencies.extend(
            candidate
                .dependencies
                .drain(..)
                .map(|dependency| (dependency.file_type, dependency.file_id)),
        );
        meta.regions.push(candidate.meta);
    }
    meta.dependency_objects = dependencies
        .into_iter()
        .map(|(file_type, file_id)| {
            let mut dependency = FileDependency::new();
            dependency.file_type = file_type;
            dependency.file_id = file_id;
            dependency
        })
        .collect::<Vec<_>>()
        .into();
    validate_archived_dependencies(dfs, meta.cluster_id, &meta.dependency_objects).await?;
    Ok(meta)
}

/// Returns the object key used for a committed-log manifest associated with a
/// normal cluster backup.
pub fn raft_log_backup_file_full_path(
    prefix: String,
    name: String,
    backup_ts: Option<u64>,
) -> String {
    format!(
        "{}.raft-log",
        backup_file_full_path(prefix, name, backup_ts)
    )
}

/// Builds and publishes the immutable committed-log manifest for one keyspace.
pub async fn publish_raft_log_backup_meta(
    dfs: &dyn Dfs,
    cluster_meta: &ClusterBackupMeta,
    keyspace_id: u32,
    name: String,
) -> Result<(String, RaftLogBackupMeta)> {
    let meta = build_raft_log_backup_meta(dfs, cluster_meta, keyspace_id).await?;
    let key = raft_log_backup_file_full_path(dfs.get_prefix(), name, Some(cluster_meta.backup_ts));
    dfs.put_object(
        key.clone(),
        Bytes::from(meta.write_to_bytes().unwrap()),
        key.clone(),
    )
    .await?;
    Ok((key, meta))
}

/// Loads the committed-log manifest published beside `backup_name`.
pub fn load_raft_log_backup_meta(dfs: &dyn Dfs, backup_name: &str) -> Result<RaftLogBackupMeta> {
    if backup_name.is_empty() {
        return Err(committed_log_error("backup name must not be empty"));
    }
    let key = raft_log_backup_file_full_path(dfs.get_prefix(), backup_name.to_owned(), None);
    let data = dfs.get_runtime().block_on(dfs.get_object(
        key.clone(),
        key,
        GetObjectOptions::default(),
    ))?;
    let mut meta = RaftLogBackupMeta::new();
    meta.merge_from_bytes(&data)
        .map_err(|err| committed_log_error(format!("invalid manifest: {err}")))?;
    Ok(meta)
}

/// Restores one keyspace from the committed Raft log manifest published beside
/// a normal backup.
///
/// Segment replay first creates a bounded temporary rfengine. The remaining
/// lock resolution, flush, region alignment, snapshot delivery, and file
/// retention stages are shared with normal native BR restoration.
#[allow(clippy::too_many_arguments)]
pub fn restore_keyspace_from_committed_log(
    keyspace_id: u32,
    target_keyspace_id: u32,
    backup_name: &str,
    working_path: Option<PathBuf>,
    dfs: Arc<dyn Dfs>,
    config: RestoreConfig,
    pd_client: Arc<dyn PdClient>,
    pd_control: Option<PdControl>,
    runtime: &Runtime,
    master_key: Option<MasterKey>,
    reporter: Arc<dyn ReportRestoreStepTrait>,
    object_cache: Option<ObjectCache>,
    limiter: Option<Arc<ThroughputLimiter>>,
) -> Result<RestoredKeyspace> {
    if target_keyspace_id != keyspace_id
        && (ApiV2::is_default_keyspace(keyspace_id)
            || ApiV2::is_default_keyspace(target_keyspace_id))
    {
        return Err(Error::RestoreWithDefaultKeyspace);
    }

    let (working_path, _working_guard) = match working_path {
        Some(path) => {
            fs::create_dir_all(&path).map_err(|err| Error::Other(Box::new(err)))?;
            (path, None)
        }
        None => {
            let temp_dir = TempDirBuilder::new()
                .prefix("committed-log-restore")
                .tempdir()
                .map_err(|err| Error::Other(Box::new(err)))?;
            (temp_dir.path().to_path_buf(), Some(temp_dir))
        }
    };

    reporter.report_step(RestoreStep::LoadBackupMeta);
    let (cluster_meta, _) = load_norm_backup_meta(dfs.clone(), backup_name)?;
    let raft_log_meta = load_raft_log_backup_meta(dfs.as_ref(), backup_name)?;
    validate_raft_log_backup_meta(&raft_log_meta, &cluster_meta, keyspace_id)?;
    dfs.get_runtime().block_on(restore_archived_dependencies(
        dfs.as_ref(),
        raft_log_meta.cluster_id,
        &raft_log_meta.dependency_objects,
    ))?;

    let engine_dir = TempDirBuilder::new()
        .prefix("committed-log-rfengine")
        .tempdir_in(&working_path)
        .map_err(|err| Error::Other(Box::new(err)))?;
    let raft_engine = materialize_raft_log_engine(dfs.as_ref(), &raft_log_meta, engine_dir.path())?;
    let mut raft_engines = TiKvHashMap::default();
    raft_engines.insert(COMMITTED_LOG_RESTORE_STORE_ID, raft_engine);
    let prebuilt_txn_chunk_ids = raft_log_meta
        .dependency_objects
        .iter()
        .filter(|dependency| dependency.file_type == FileType::TxnChunk as u32)
        .map(|dependency| dependency.file_id)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();

    reporter.report_step(RestoreStep::ExtractBackupShards);
    let mut cluster = BackupCluster::new_opt(BackupClusterOptions {
        cluster_meta,
        path: working_path,
        pd_client: pd_client.clone(),
        pd_control,
        dfs,
        restore_conf: config.clone(),
        object_cache,
        rfengine_cache: None,
        keyspace_id,
        target_keyspace_id,
        truncate_ts: raft_log_meta.backup_ts,
        archiving: false,
        archive_reader: None,
        load_all_tables: false,
        override_dfs: None,
        offline_packing: false,
        prebuilt_raft_engines: Some(raft_engines),
        prebuilt_txn_chunk_ids: Some(prebuilt_txn_chunk_ids),
        logical_replay_only: true,
        master_key,
    })?;

    resolve_flush_and_restore_cluster(&mut cluster, config, runtime, reporter, limiter, None, None)
}

#[cfg(test)]
mod tests {
    use kvengine::ShardRange;
    use kvproto::metapb::RegionEpoch;
    use raft::eraftpb::{Entry, EntryType};
    use rfstore::store::{load_raft_engine_meta, peer_storage::encode_snap_data};

    use super::*;

    fn candidate(
        region_id: u64,
        start_key: Vec<u8>,
        end_key: Vec<u8>,
        exported_index: u64,
    ) -> RegionCandidate {
        let mut meta = RegionBackupMeta::new();
        meta.region_id = region_id;
        meta.start_key = start_key;
        meta.end_key = end_key;
        meta.base_segment_id = region_id;
        meta.end_segment_id = region_id;
        meta.exported_index = exported_index;
        RegionCandidate {
            meta,
            dependencies: Vec::new(),
        }
    }

    #[test]
    fn test_select_complete_region_tree_with_overlaps() {
        let start = b"a".to_vec();
        let end = b"z".to_vec();
        let selected = select_region_tree(
            vec![
                candidate(1, start.clone(), b"m".to_vec(), 10),
                candidate(2, b"m".to_vec(), end.clone(), 10),
                candidate(3, start.clone(), b"f".to_vec(), 20),
                candidate(4, b"g".to_vec(), end.clone(), 20),
            ],
            &start,
            &end,
        )
        .unwrap();
        assert_eq!(
            selected
                .iter()
                .map(|candidate| candidate.meta.region_id)
                .collect::<Vec<_>>(),
            vec![1, 2]
        );
    }

    #[test]
    fn test_reject_incomplete_region_tree() {
        assert!(
            select_region_tree(
                vec![
                    candidate(1, b"a".to_vec(), b"m".to_vec(), 10),
                    candidate(2, b"n".to_vec(), b"z".to_vec(), 10),
                ],
                b"a",
                b"z",
            )
            .is_none()
        );
    }

    fn replay_fixture(exported_index: u64) -> (RaftLogBackupMeta, RaftLogBaseline) {
        let keyspace_id = 42;
        let (raw_start_key, raw_end_key) = ApiV2::get_keyspace_range_by_id(keyspace_id);
        let (start_key, end_key) = keyspace_region_range(keyspace_id);
        let region_id = 7;
        let epoch_version = 9;
        let baseline_index = 5;
        let baseline_term = 3_u64;

        let mut region = metapb::Region::default();
        region.id = region_id;
        region.region_epoch = protobuf::SingularPtrField::some(RegionEpoch {
            version: epoch_version,
            ..Default::default()
        });
        region.start_key = start_key.clone();
        region.end_key = end_key.clone();

        let mut shard_meta = ShardMeta::default();
        shard_meta.engine_id = COMMITTED_LOG_RESTORE_STORE_ID;
        shard_meta.id = region_id;
        shard_meta.ver = epoch_version;
        shard_meta.range = ShardRange::new(&raw_start_key, &raw_end_key);
        shard_meta.seq = baseline_index;
        shard_meta.data_sequence = baseline_index;
        shard_meta.set_property(TERM_KEY, &baseline_term.to_le_bytes());
        let mut parent_meta = shard_meta.clone();
        parent_meta.ver -= 1;
        shard_meta.parent = Some(Box::new(parent_meta));
        let snapshot_data = encode_snap_data(&region, &shard_meta.to_change_set());
        let mut baseline = RaftLogBaseline::new();
        baseline.region_id = region_id;
        baseline.epoch_version = epoch_version;
        baseline.start_key = start_key.clone();
        baseline.end_key = end_key.clone();
        baseline.index = baseline_index;
        baseline.term = baseline_term;
        baseline.snapshot_data = snapshot_data.to_vec();

        let mut region_meta = RegionBackupMeta::new();
        region_meta.region_id = region_id;
        region_meta.epoch_version = epoch_version;
        region_meta.start_key = start_key;
        region_meta.end_key = end_key;
        region_meta.base_segment_id = 10;
        region_meta.end_segment_id = 12;
        region_meta.exported_index = exported_index;
        let mut backup_meta = RaftLogBackupMeta::new();
        backup_meta.cluster_id = 1;
        backup_meta.keyspace_id = keyspace_id;
        backup_meta.regions.push(region_meta);
        (backup_meta, baseline)
    }

    fn entry(index: u64, data: &[u8]) -> Entry {
        let mut entry = Entry::default();
        entry.index = index;
        entry.term = 4;
        entry.set_entry_type(EntryType::EntryNormal);
        entry.data = data.to_vec().into();
        entry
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

    fn open_replay_engine() -> (tempfile::TempDir, rfengine::RfEngine) {
        let dir = tempfile::tempdir().unwrap();
        let engine = rfengine::RfEngine::open(
            dir.path(),
            &rfengine::RfEngineConfig::default(),
            Some(dir.path()),
            None,
        )
        .unwrap();
        engine.set_engine_id(COMMITTED_LOG_RESTORE_STORE_ID);
        (dir, engine)
    }

    #[test]
    fn test_replay_segments_with_identical_duplicate() {
        let (meta, baseline) = replay_fixture(8);
        let (_dir, engine) = open_replay_engine();
        let mut replay = SegmentReplay::new(&meta);

        let mut baseline_segment = RaftEntrySegment::new();
        baseline_segment.segment_id = 10;
        baseline_segment.baselines.push(baseline);
        replay.replay_segment(&engine, &baseline_segment).unwrap();

        let entry6 = entry(6, b"six");
        let entry7 = entry(7, b"seven");
        let mut first_entries = RaftEntrySegment::new();
        first_entries.segment_id = 11;
        first_entries.entries.push(record_entry(7, &entry6));
        first_entries.entries.push(record_entry(7, &entry7));
        replay.replay_segment(&engine, &first_entries).unwrap();

        let entry8 = entry(8, b"eight");
        let mut overlapping_entries = RaftEntrySegment::new();
        overlapping_entries.segment_id = 12;
        overlapping_entries.entries.push(record_entry(7, &entry6));
        overlapping_entries.entries.push(record_entry(7, &entry7));
        overlapping_entries.entries.push(record_entry(7, &entry8));
        replay
            .replay_segment(&engine, &overlapping_entries)
            .unwrap();
        replay.finish(&engine).unwrap();

        assert_eq!(engine.get_raft_entry(7, 6).unwrap(), entry6);
        assert_eq!(engine.get_raft_entry(7, 8).unwrap(), entry8);
        let recovered_meta = load_raft_engine_meta(&engine, 7).unwrap();
        assert_eq!(recovered_meta.get_snapshot().data_sequence, 5);
        assert!(!recovered_meta.has_parent());
    }

    #[test]
    fn test_reject_conflicting_duplicate_entry() {
        let (meta, baseline) = replay_fixture(7);
        let (_dir, engine) = open_replay_engine();
        let mut replay = SegmentReplay::new(&meta);

        let mut baseline_segment = RaftEntrySegment::new();
        baseline_segment.segment_id = 10;
        baseline_segment.baselines.push(baseline);
        replay.replay_segment(&engine, &baseline_segment).unwrap();

        let mut first_entry = RaftEntrySegment::new();
        first_entry.segment_id = 11;
        first_entry.entries.push(record_entry(7, &entry(6, b"a")));
        replay.replay_segment(&engine, &first_entry).unwrap();

        let mut conflict = RaftEntrySegment::new();
        conflict.segment_id = 12;
        conflict.entries.push(record_entry(7, &entry(6, b"b")));
        assert!(replay.replay_segment(&engine, &conflict).is_err());
    }

    #[test]
    fn test_reject_entry_gap() {
        let (meta, baseline) = replay_fixture(7);
        let (_dir, engine) = open_replay_engine();
        let mut replay = SegmentReplay::new(&meta);

        let mut segment = RaftEntrySegment::new();
        segment.segment_id = 10;
        segment.baselines.push(baseline);
        replay.replay_segment(&engine, &segment).unwrap();

        let mut gap = RaftEntrySegment::new();
        gap.segment_id = 11;
        gap.entries.push(record_entry(7, &entry(7, b"seven")));
        assert!(replay.replay_segment(&engine, &gap).is_err());
    }
}
