// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::{BTreeSet, HashMap, HashSet},
    fs,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use api_version::ApiV2;
use bytes::{Buf, Bytes};
use cloud_encryption::MasterKey;
use collections::HashMap as TiKvHashMap;
use engine_traits::GetObjectOptions;
use http::Request;
use hyper::Body;
use kvengine::{
    ShardMeta,
    dfs::{DFSConfig, Dfs, FileType, new_dfs_from_config},
};
use kvproto::metapb::{self, Store};
use pd_client::{PdClient, pd_control::PdControl, util::get_all_stores_except_tiflash};
use protobuf::Message;
use raft::eraftpb;
use rfenginepb::{
    ClusterBackupMeta, CommittedLogBackupMeta, RaftEntryRecord, RaftEntrySegment, RaftLogBaseline,
    RegionExportState,
};
use rfstore::store::{
    TERM_KEY,
    peer_storage::decode_snap_data,
    worker::raft_log_export::{RAFT_ENTRY_SEGMENT_OBJECT_PREFIX, decode_segment, restore_entry},
    write_synthetic_recovery_peer,
};
use security::SecurityManager;
use slog_global::{info, warn};
use tempfile::Builder as TempDirBuilder;
use tikv_util::time::Instant;
use tokio::runtime::Runtime;
use txn_types::Key;

use crate::{
    backup::backup_file_full_path_in,
    common::send_request_to_store,
    error::{Error, Result},
    limiter::ThroughputLimiter,
    metrics::NATIVE_BR_COMMITTED_LOG_SEGMENT_PHYSICAL_BYTES,
    restore::RestoreConfig,
    restore_keyspace::{
        BackupCluster, BackupClusterOptions, ObjectCache, ReportRestoreStepTrait, RestoreStep,
        RestoredKeyspace, resolve_flush_and_restore_cluster,
    },
};

mod stats;

pub use stats::{CommittedLogStorageStats, collect_committed_log_storage_stats};

pub(crate) const COMMITTED_LOG_BACKUP_DIR: &str = "committed_log_backup";
/// Store ID used by the temporary rfengine built for committed-log restore.
pub const COMMITTED_LOG_RESTORE_STORE_ID: u64 = 1;

fn committed_log_backup_file_full_path(
    prefix: String,
    name: String,
    backup_ts: Option<u64>,
) -> String {
    backup_file_full_path_in(prefix, COMMITTED_LOG_BACKUP_DIR, name, backup_ts)
}

/// Collects one committed-log checkpoint and publishes its manifest.
pub(crate) fn backup(
    dfs_config: DFSConfig,
    timeout: Duration,
    keyspace_id: u32,
    pd_client: &dyn PdClient,
    backup_ts: u64,
) -> Result<String> {
    let begin = Instant::now();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .thread_name("committed-log-backup")
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let dfs = new_dfs_from_config(dfs_config);
    let stores = get_all_stores_except_tiflash(pd_client)?;
    let cluster_id = pd_client.get_cluster_id()?;
    let candidates = runtime.block_on(backup_stores(cluster_id, pd_client, stores, timeout))?;
    let backup_key = runtime.block_on(publish_committed_log_backup_meta(
        dfs.as_ref(),
        cluster_id,
        backup_ts,
        candidates,
        keyspace_id,
    ))?;
    info!(
        "committed-log backup cluster_id:{}, keyspace_id:{}, backup_ts:{}, path:{}",
        cluster_id, keyspace_id, backup_ts, backup_key,
    );
    info!("committed-log backup done"; "takes" => ?begin.saturating_elapsed());
    Ok(backup_key)
}

async fn backup_stores(
    cluster_id: u64,
    pd_client: &dyn PdClient,
    stores: Vec<Store>,
    timeout: Duration,
) -> Result<Vec<RegionExportState>> {
    let mut tasks = tokio::task::JoinSet::new();
    for store in stores {
        let security_mgr = pd_client.get_security_mgr();
        tasks.spawn(async move {
            let result = backup_store(cluster_id, &store, &security_mgr, timeout).await;
            (store.id, result)
        });
    }

    let mut candidates = Vec::new();
    while let Some(result) = tasks.join_next().await {
        let (store_id, result) = result.map_err(|err| {
            Error::BackupError(format!("committed-log backup store task failed: {err:?}"))
        })?;
        match result {
            Ok(states) => candidates.extend(states),
            Err(err) => warn!("committed-log backup store failed";
                "store" => store_id, "err" => ?err),
        }
    }
    Ok(candidates)
}

async fn backup_store(
    cluster_id: u64,
    store: &Store,
    security_mgr: &SecurityManager,
    timeout: Duration,
) -> Result<Vec<RegionExportState>> {
    let uri = security_mgr
        .build_uri(format!("{}/committed-log/backup", &store.status_address))
        .unwrap();
    let req = Request::post(uri.clone())
        .body(Body::from(cluster_id.to_string()))
        .unwrap();
    let client = security_mgr.http_client(hyper::Client::builder())?;
    let (_, resp) = send_request_to_store(req, store, &client, timeout).await?;
    let mut meta = CommittedLogBackupMeta::new();
    meta.merge_from_bytes(&resp).unwrap();
    Ok(meta.take_regions().into_vec())
}

fn select_baseline<'a>(
    baselines: &'a [RaftLogBaseline],
    region_id: u64,
    epoch_version: u64,
    start_key: &[u8],
    end_key: &[u8],
    exported_index: u64,
) -> Option<&'a RaftLogBaseline> {
    baselines
        .iter()
        .filter(|baseline| {
            baseline.region_id == region_id
                && baseline.epoch_version == epoch_version
                && baseline.start_key == start_key
                && baseline.end_key == end_key
                && baseline.index <= exported_index
        })
        .max_by_key(|baseline| baseline.index)
}

fn select_region_tree(
    mut candidates: Vec<RegionExportState>,
    keyspace_start: &[u8],
    keyspace_end: &[u8],
) -> Option<Vec<RegionExportState>> {
    candidates.retain(|candidate| {
        candidate.start_key.as_slice() >= keyspace_start
            && candidate.end_key.as_slice() <= keyspace_end
            && candidate.start_key < candidate.end_key
    });
    candidates.sort_by(|left, right| {
        left.start_key
            .cmp(&right.start_key)
            .then_with(|| right.epoch_version.cmp(&left.epoch_version))
            .then_with(|| right.exported_index.cmp(&left.exported_index))
            .then_with(|| right.base_segment_id.cmp(&left.base_segment_id))
            .then_with(|| left.region_id.cmp(&right.region_id))
    });

    let mut path = Vec::<RegionExportState>::new();
    let mut used_regions = HashSet::new();
    for candidate in candidates {
        // The first candidate at an uncovered start key has the newest epoch.
        // Do not fall back to an older topology if that choice leaves a gap.
        let expected_start = path
            .last()
            .map_or(keyspace_start, |selected| selected.end_key.as_slice());
        match candidate.start_key.as_slice().cmp(expected_start) {
            std::cmp::Ordering::Less => continue,
            std::cmp::Ordering::Greater => return None,
            std::cmp::Ordering::Equal => {}
        }
        if !used_regions.insert(candidate.region_id) {
            return None;
        }
        let complete = candidate.end_key.as_slice() == keyspace_end;
        path.push(candidate);
        if complete {
            return Some(path);
        }
    }
    None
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

fn validate_region_tree(meta: &CommittedLogBackupMeta) -> Result<()> {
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
    let mut previous_end = None;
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
        if region.start_key >= region.end_key
            || previous_end.is_some_and(|end| region.start_key.as_slice() != end)
        {
            return Err(committed_log_error(format!(
                "region {} does not continue the keyspace region tree",
                region.region_id
            )));
        }
        previous_end = Some(region.end_key.as_slice());
    }
    Ok(())
}

/// Validates a self-contained committed-log backup meta.
pub fn validate_committed_log_backup_meta(meta: &CommittedLogBackupMeta) -> Result<()> {
    if meta.cluster_id == 0 {
        return Err(committed_log_error("manifest has no valid cluster ID"));
    }
    validate_region_tree(meta)
}

struct ReplayRegion {
    target: RegionExportState,
    peer_id: u64,
    region: Option<metapb::Region>,
    meta: Option<ShardMeta>,
    next_index: u64,
    last_term: u64,
    complete: bool,
}

impl ReplayRegion {
    fn new(target: RegionExportState) -> Self {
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
                "region {} baseline segment {} was replayed more than once",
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
    fn new(meta: &CommittedLogBackupMeta) -> Self {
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

    fn region_progress(&self) -> (u64, u64) {
        let total = self.regions.len() as u64;
        (total - self.remaining as u64, total)
    }

    fn replay_segment(&mut self, segment: &RaftEntrySegment) -> Result<()> {
        if !segment.entries.is_empty() {
            return Err(committed_log_error(format!(
                "main segment {} contains entries",
                segment.segment_id
            )));
        }
        for region_id in self
            .baseline_regions
            .get(&segment.segment_id)
            .into_iter()
            .flatten()
        {
            let region = self.regions.get_mut(region_id).unwrap();
            let baseline = select_baseline(
                &segment.baselines,
                region.target.region_id,
                region.target.epoch_version,
                &region.target.start_key,
                &region.target.end_key,
                region.target.exported_index,
            )
            .ok_or_else(|| {
                committed_log_error(format!(
                    "segment {} is missing the baseline for region {}",
                    segment.segment_id, region.target.region_id
                ))
            })?;
            let was_complete = region.complete;
            region.load_baseline(baseline)?;
            if !was_complete && region.complete {
                self.remaining -= 1;
            }
        }

        Ok(())
    }

    fn replay_entries(
        &mut self,
        engine: &rfengine::RfEngine,
        segment_id: u64,
        entries: &[RaftEntryRecord],
    ) -> Result<()> {
        let mut wb = rfengine::WriteBatch::new();
        let mut current_entries = HashMap::new();
        for record in entries {
            let Some(region) = self.regions.get_mut(&record.region_id) else {
                continue;
            };
            if segment_id < region.target.base_segment_id
                || segment_id > region.target.end_segment_id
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
    meta: &CommittedLogBackupMeta,
    mut report_progress: impl FnMut(u64, u64),
) -> Result<()> {
    let cluster_id = meta.cluster_id;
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
    let keyspace_id =
        ApiV2::get_u32_keyspace_id_by_key(&meta.regions[0].start_key).unwrap_or_default();
    let mut replay = SegmentReplay::new(meta);
    let (mut completed_regions, total_regions) = replay.region_progress();
    report_progress(completed_regions, total_regions);
    let mut start_after = format!(
        "{:016x}.{}",
        minimum_segment_id - 1,
        FileType::RaftLogSegment.suffix()
    );
    let mut previous_segment_id = 0;

    loop {
        let (mut objects, next_start_after) = dfs
            .list_objects(&start_after, Some(RAFT_ENTRY_SEGMENT_OBJECT_PREFIX), None)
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
            NATIVE_BR_COMMITTED_LOG_SEGMENT_PHYSICAL_BYTES.observe(data.len() as f64);
            let segment = decode_segment(&data)
                .map_err(|err| committed_log_error(format!("invalid segment: {err}")))?;
            if segment.segment_id != segment_id {
                return Err(committed_log_error(format!(
                    "segment object {} contains segment {}",
                    segment_id, segment.segment_id
                )));
            }
            if segment.cluster_id != cluster_id {
                return Err(committed_log_error(format!(
                    "segment {} belongs to cluster {}, expected {}",
                    segment_id, segment.cluster_id, cluster_id
                )));
            }
            replay.replay_segment(&segment)?;
            for data_file in segment
                .segment_data
                .iter()
                .filter(|data| data.keyspace_id == keyspace_id)
                .flat_map(|data| &data.data_files)
            {
                if data_file.compression_type != rfengine::CompressionType::NoCompression.to() {
                    return Err(committed_log_error(format!(
                        "unsupported segment data compression type {}",
                        data_file.compression_type
                    )));
                }
                let key = dfs.file_key(data_file.id, FileType::RaftLogSegmentData);
                let data = dfs.get_runtime().block_on(dfs.get_object(
                    key.clone(),
                    key,
                    GetObjectOptions::default(),
                ))?;
                NATIVE_BR_COMMITTED_LOG_SEGMENT_PHYSICAL_BYTES.observe(data.len() as f64);
                let data_segment = decode_segment(&data).map_err(|err| {
                    committed_log_error(format!(
                        "invalid segment data file {}: {err}",
                        data_file.id
                    ))
                })?;
                if data_segment.segment_id != data_file.id
                    || data_segment.cluster_id != cluster_id
                    || !data_segment.baselines.is_empty()
                    || !data_segment.segment_data.is_empty()
                {
                    return Err(committed_log_error(format!(
                        "invalid segment data file {} contents",
                        data_file.id
                    )));
                }
                replay.replay_entries(engine, segment_id, &data_segment.entries)?;
            }
            let (current_completed, _) = replay.region_progress();
            if current_completed != completed_regions {
                completed_regions = current_completed;
                report_progress(completed_regions, total_regions);
            }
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
    meta: &CommittedLogBackupMeta,
    engine_path: &Path,
) -> Result<rfengine::RfEngine> {
    materialize_raft_log_engine_with_progress(dfs, meta, engine_path, |_, _| {})
}

fn materialize_raft_log_engine_with_progress(
    dfs: &dyn Dfs,
    meta: &CommittedLogBackupMeta,
    engine_path: &Path,
    report_progress: impl FnMut(u64, u64),
) -> Result<rfengine::RfEngine> {
    validate_region_tree(meta)?;
    fs::create_dir_all(engine_path).map_err(|err| Error::Other(Box::new(err)))?;
    let engine = rfengine::RfEngine::open(
        engine_path,
        &rfengine::RfEngineConfig::default(),
        Some(engine_path),
        None,
    )?;
    engine.set_engine_id(COMMITTED_LOG_RESTORE_STORE_ID);
    replay_listed_segments(dfs, &engine, meta, report_progress)?;
    Ok(engine)
}

/// Builds a self-contained committed-log backup meta from the durable
/// candidates returned by store backup RPCs.
///
/// The selected regions form one exact, gap-free path across the keyspace. A
/// transiently incomplete split or merge therefore fails the build and can be
/// retried without publishing partial metadata.
pub(crate) fn build_committed_log_backup_meta(
    candidates: Vec<RegionExportState>,
    cluster_id: u64,
    backup_ts: u64,
    keyspace_id: u32,
) -> Result<CommittedLogBackupMeta> {
    let (keyspace_start, keyspace_end) = keyspace_region_range(keyspace_id);
    let selected =
        select_region_tree(candidates, &keyspace_start, &keyspace_end).ok_or_else(|| {
            Error::BackupError(format!(
                "committed raft log candidates do not completely cover keyspace {keyspace_id}"
            ))
        })?;

    let mut meta = CommittedLogBackupMeta::new();
    meta.cluster_id = cluster_id;
    meta.backup_ts = backup_ts;
    for state in selected {
        meta.regions.push(state);
    }
    Ok(meta)
}

/// Builds and publishes one self-contained committed-log backup meta.
pub(crate) async fn publish_committed_log_backup_meta(
    dfs: &dyn Dfs,
    cluster_id: u64,
    backup_ts: u64,
    candidates: Vec<RegionExportState>,
    keyspace_id: u32,
) -> Result<String> {
    let meta = build_committed_log_backup_meta(candidates, cluster_id, backup_ts, keyspace_id)?;
    let first_region = &meta.regions[0];
    let mut min_base_segment_id = first_region.base_segment_id;
    let mut max_end_segment_id = first_region.end_segment_id;
    let mut min_exported_index = first_region.exported_index;
    let mut max_exported_index = first_region.exported_index;
    for region in meta.regions.iter().skip(1) {
        min_base_segment_id = min_base_segment_id.min(region.base_segment_id);
        max_end_segment_id = max_end_segment_id.max(region.end_segment_id);
        min_exported_index = min_exported_index.min(region.exported_index);
        max_exported_index = max_exported_index.max(region.exported_index);
    }
    let key = committed_log_backup_file_full_path(dfs.get_prefix(), String::new(), Some(backup_ts));
    let data = Bytes::from(meta.write_to_bytes().unwrap());
    let manifest_size = data.len();
    dfs.put_object(key.clone(), data, key.clone()).await?;
    info!("published committed-log backup meta";
        "path" => &key,
        "keyspace_id" => keyspace_id,
        "backup_ts" => backup_ts,
        "selected_region_count" => meta.regions.len(),
        "min_base_segment_id" => min_base_segment_id,
        "max_end_segment_id" => max_end_segment_id,
        "min_exported_index" => min_exported_index,
        "max_exported_index" => max_exported_index,
        "manifest_size" => manifest_size);
    Ok(key)
}

/// Loads one self-contained committed-log backup meta.
pub fn load_committed_log_backup_meta(
    dfs: &dyn Dfs,
    backup_name: &str,
) -> Result<CommittedLogBackupMeta> {
    if backup_name.is_empty() {
        return Err(committed_log_error("backup name must not be empty"));
    }
    let key = committed_log_backup_file_full_path(dfs.get_prefix(), backup_name.to_owned(), None);
    let data = dfs.get_runtime().block_on(dfs.get_object(
        key.clone(),
        key,
        GetObjectOptions::default(),
    ))?;
    decode_committed_log_backup_meta(&data)
}

fn decode_committed_log_backup_meta(data: &[u8]) -> Result<CommittedLogBackupMeta> {
    let mut meta = CommittedLogBackupMeta::new();
    meta.merge_from_bytes(data)
        .map_err(|err| committed_log_error(format!("invalid manifest: {err}")))?;
    Ok(meta)
}

/// Shared infrastructure required to restore a committed-log backup.
pub struct CommittedLogRestoreContext {
    pub dfs: Arc<dyn Dfs>,
    pub config: RestoreConfig,
    pub pd_client: Arc<dyn PdClient>,
    pub pd_control: Option<PdControl>,
    pub master_key: Option<MasterKey>,
    pub object_cache: Option<ObjectCache>,
    pub limiter: Option<Arc<ThroughputLimiter>>,
}

/// Restores one keyspace from a self-contained committed-log backup meta.
///
/// Segment replay first creates a bounded temporary rfengine. The remaining
/// lock resolution, flush, region alignment, snapshot delivery, and file
/// retention stages are shared with normal native BR restoration.
pub fn restore_keyspace_from_committed_log(
    keyspace_id: u32,
    target_keyspace_id: u32,
    backup_name: &str,
    working_path: Option<PathBuf>,
    context: CommittedLogRestoreContext,
    runtime: &Runtime,
    reporter: Arc<dyn ReportRestoreStepTrait>,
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
    let backup_meta = load_committed_log_backup_meta(context.dfs.as_ref(), backup_name)?;
    validate_committed_log_backup_meta(&backup_meta)?;
    let backup_ts = backup_meta.backup_ts;

    let engine_dir = TempDirBuilder::new()
        .prefix("committed-log-rfengine")
        .tempdir_in(&working_path)
        .map_err(|err| Error::Other(Box::new(err)))?;
    reporter.report_step(RestoreStep::ReplayCommittedLog);
    let raft_engine = materialize_raft_log_engine_with_progress(
        context.dfs.as_ref(),
        &backup_meta,
        engine_dir.path(),
        |finished, total| {
            reporter.report_step_progress(
                RestoreStep::ReplayCommittedLog,
                crate::restore_keyspace::RestoreStepProgress::Regions { total, finished },
            );
        },
    )?;
    let mut raft_engines = TiKvHashMap::default();
    raft_engines.insert(COMMITTED_LOG_RESTORE_STORE_ID, raft_engine);
    let prebuilt_txn_chunk_ids = backup_meta
        .regions
        .iter()
        .flat_map(|region| region.dependency_objects.iter())
        .filter(|dependency| dependency.file_type == FileType::TxnChunk as u32)
        .map(|dependency| dependency.file_id)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let mut cluster_meta = ClusterBackupMeta::new();
    cluster_meta.cluster_id = backup_meta.cluster_id;
    cluster_meta.backup_ts = backup_ts;

    reporter.report_step(RestoreStep::ExtractBackupShards);
    let mut cluster = BackupCluster::new_opt(BackupClusterOptions {
        cluster_meta,
        path: working_path,
        pd_client: context.pd_client,
        pd_control: context.pd_control,
        dfs: context.dfs,
        restore_conf: context.config.clone(),
        object_cache: context.object_cache,
        rfengine_cache: None,
        keyspace_id,
        target_keyspace_id,
        truncate_ts: backup_ts,
        archiving: false,
        archive_reader: None,
        load_all_tables: false,
        override_dfs: None,
        offline_packing: false,
        prebuilt_raft_engines: Some(raft_engines),
        prebuilt_txn_chunk_ids: Some(prebuilt_txn_chunk_ids),
        logical_replay_only: true,
        master_key: context.master_key,
    })?;

    resolve_flush_and_restore_cluster(
        &mut cluster,
        context.config,
        runtime,
        reporter,
        context.limiter,
        None,
        None,
    )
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
        epoch_version: u64,
        exported_index: u64,
    ) -> RegionExportState {
        let mut state = RegionExportState::new();
        state.region_id = region_id;
        state.epoch_version = epoch_version;
        state.start_key = start_key;
        state.end_key = end_key;
        state.base_segment_id = region_id;
        state.end_segment_id = region_id;
        state.exported_index = exported_index;
        state
    }

    #[test]
    fn test_select_newest_complete_region_tree_with_overlaps() {
        let start = b"a".to_vec();
        let end = b"z".to_vec();
        let selected = select_region_tree(
            vec![
                candidate(1, start.clone(), b"m".to_vec(), 10, 100),
                candidate(2, b"m".to_vec(), end.clone(), 10, 100),
                candidate(3, start.clone(), b"f".to_vec(), 20, 20),
                candidate(4, b"f".to_vec(), end.clone(), 20, 20),
            ],
            &start,
            &end,
        )
        .unwrap();
        assert_eq!(
            selected
                .iter()
                .map(|state| state.region_id)
                .collect::<Vec<_>>(),
            vec![3, 4]
        );
    }

    #[test]
    fn test_reject_incomplete_newer_region_tree_without_fallback() {
        let start = b"a".to_vec();
        let end = b"z".to_vec();
        assert!(
            select_region_tree(
                vec![
                    candidate(1, start.clone(), b"m".to_vec(), 10, 100),
                    candidate(2, b"m".to_vec(), end.clone(), 10, 100),
                    candidate(3, start.clone(), b"f".to_vec(), 20, 20),
                    candidate(4, b"g".to_vec(), end.clone(), 20, 20),
                ],
                &start,
                &end,
            )
            .is_none()
        );
    }

    #[test]
    fn test_reject_incomplete_region_tree() {
        assert!(
            select_region_tree(
                vec![
                    candidate(1, b"a".to_vec(), b"m".to_vec(), 10, 10),
                    candidate(2, b"n".to_vec(), b"z".to_vec(), 10, 10),
                ],
                b"a",
                b"z",
            )
            .is_none()
        );
    }

    fn replay_fixture(exported_index: u64) -> (CommittedLogBackupMeta, RaftLogBaseline) {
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

        let mut region_state = RegionExportState::new();
        region_state.region_id = region_id;
        region_state.epoch_version = epoch_version;
        region_state.start_key = start_key;
        region_state.end_key = end_key;
        region_state.base_segment_id = 10;
        region_state.end_segment_id = 12;
        region_state.exported_index = exported_index;
        let mut backup_meta = CommittedLogBackupMeta::new();
        backup_meta.cluster_id = 1;
        backup_meta.regions.push(region_state);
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
    fn test_reject_entries_in_main_segment() {
        let (meta, _) = replay_fixture(7);
        let mut replay = SegmentReplay::new(&meta);
        let mut segment = RaftEntrySegment::new();
        segment.segment_id = 10;
        segment.entries.push(record_entry(7, &entry(6, b"six")));

        assert!(replay.replay_segment(&segment).is_err());
    }

    #[test]
    fn test_replay_segments_with_identical_duplicate() {
        let (meta, baseline) = replay_fixture(8);
        let (_dir, engine) = open_replay_engine();
        let mut replay = SegmentReplay::new(&meta);
        assert_eq!(replay.region_progress(), (0, 1));

        let mut baseline_segment = RaftEntrySegment::new();
        baseline_segment.segment_id = 10;
        baseline_segment.baselines.push(baseline);
        replay.replay_segment(&baseline_segment).unwrap();
        assert_eq!(replay.region_progress(), (0, 1));

        let entry6 = entry(6, b"six");
        let entry7 = entry(7, b"seven");
        let mut first_entries = RaftEntrySegment::new();
        first_entries.segment_id = 11;
        first_entries.entries.push(record_entry(7, &entry6));
        first_entries.entries.push(record_entry(7, &entry7));
        replay
            .replay_entries(&engine, first_entries.segment_id, &first_entries.entries)
            .unwrap();
        assert_eq!(replay.region_progress(), (0, 1));

        let entry8 = entry(8, b"eight");
        let mut overlapping_entries = RaftEntrySegment::new();
        overlapping_entries.segment_id = 12;
        overlapping_entries.entries.push(record_entry(7, &entry6));
        overlapping_entries.entries.push(record_entry(7, &entry7));
        overlapping_entries.entries.push(record_entry(7, &entry8));
        replay
            .replay_entries(
                &engine,
                overlapping_entries.segment_id,
                &overlapping_entries.entries,
            )
            .unwrap();
        assert_eq!(replay.region_progress(), (1, 1));
        replay.finish(&engine).unwrap();

        assert_eq!(engine.get_raft_entry(7, 6).unwrap(), entry6);
        assert_eq!(engine.get_raft_entry(7, 8).unwrap(), entry8);
        let recovered_meta = load_raft_engine_meta(&engine, 7).unwrap();
        assert_eq!(recovered_meta.get_snapshot().data_sequence, 5);
        assert!(!recovered_meta.has_parent());
    }

    #[test]
    fn test_replay_selects_latest_eligible_baseline() {
        let (meta, baseline) = replay_fixture(8);
        let (_dir, engine) = open_replay_engine();
        let mut replay = SegmentReplay::new(&meta);

        let mut older_baseline = baseline.clone();
        older_baseline.index = baseline.index - 1;
        let mut segment = RaftEntrySegment::new();
        segment.segment_id = 10;
        segment.baselines.push(baseline);
        segment.baselines.push(older_baseline);
        let entries = (6..=8)
            .map(|index| record_entry(7, &entry(index, &[index as u8])))
            .collect::<Vec<_>>();

        replay.replay_segment(&segment).unwrap();
        replay
            .replay_entries(&engine, segment.segment_id, &entries)
            .unwrap();
        replay.finish(&engine).unwrap();
        assert_eq!(
            load_raft_engine_meta(&engine, 7)
                .unwrap()
                .get_snapshot()
                .data_sequence,
            5
        );
    }

    #[test]
    fn test_reject_conflicting_duplicate_entry() {
        let (meta, baseline) = replay_fixture(7);
        let (_dir, engine) = open_replay_engine();
        let mut replay = SegmentReplay::new(&meta);

        let mut baseline_segment = RaftEntrySegment::new();
        baseline_segment.segment_id = 10;
        baseline_segment.baselines.push(baseline);
        replay.replay_segment(&baseline_segment).unwrap();

        let mut first_entry = RaftEntrySegment::new();
        first_entry.segment_id = 11;
        first_entry.entries.push(record_entry(7, &entry(6, b"a")));
        replay
            .replay_entries(&engine, first_entry.segment_id, &first_entry.entries)
            .unwrap();

        let mut conflict = RaftEntrySegment::new();
        conflict.segment_id = 12;
        conflict.entries.push(record_entry(7, &entry(6, b"b")));
        assert!(
            replay
                .replay_entries(&engine, conflict.segment_id, &conflict.entries)
                .is_err()
        );
    }

    #[test]
    fn test_reject_entry_gap() {
        let (meta, baseline) = replay_fixture(7);
        let (_dir, engine) = open_replay_engine();
        let mut replay = SegmentReplay::new(&meta);

        let mut segment = RaftEntrySegment::new();
        segment.segment_id = 10;
        segment.baselines.push(baseline);
        replay.replay_segment(&segment).unwrap();

        let mut gap = RaftEntrySegment::new();
        gap.segment_id = 11;
        gap.entries.push(record_entry(7, &entry(7, b"seven")));
        assert!(
            replay
                .replay_entries(&engine, gap.segment_id, &gap.entries)
                .is_err()
        );
    }
}
