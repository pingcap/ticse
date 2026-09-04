// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::{BTreeSet, HashMap, HashSet},
    fs,
    path::PathBuf,
    sync::Arc,
    time::Duration,
};

use api_version::ApiV2;
use bytes::Bytes;
use cloud_encryption::MasterKey;
use engine_traits::GetObjectOptions;
use futures::{StreamExt, stream};
use http::Request;
use hyper::Body;
use kvengine::{
    ShardMeta,
    dfs::{DFSConfig, Dfs, FileType, new_dfs_from_config},
};
use kvproto::metapb::{self, Store};
use pd_client::{PdClient, pd_control::PdControl};
use protobuf::Message;
use rfenginepb::{
    CommittedLogBackupMeta, RaftEntryRecord, RaftLogBaseline, RegionExport, RegionExportState,
};
use rfstore::store::{
    CommittedLogBackupRegion, CommittedLogBackupRequest, CommittedLogReplayTarget,
    CommittedLogReplayer,
    peer_storage::decode_snap_data,
    worker::raft_log_export::{
        RAFT_ENTRY_SEGMENT_OBJECT_PREFIX, decode_segment, decode_segment_data_file, restore_entry,
    },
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
        BackupCluster, CommittedLogBaselineShard, ReportRestoreStepTrait, RestoreStep,
        RestoredKeyspace, resolve_flush_and_restore_cluster, scan_keyspace_regions,
    },
};

mod stats;

pub use stats::{CommittedLogStorageStats, collect_committed_log_storage_stats};

pub(crate) const COMMITTED_LOG_BACKUP_DIR: &str = "committed_log_backup";
pub(super) const COMMITTED_LOG_SHARD_META_ENGINE_ID: u64 = 0;
const REGION_RECONCILE_INTERVAL: Duration = Duration::from_millis(200);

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
    let cluster_id = pd_client.get_cluster_id()?;
    let candidates = runtime
        .block_on(async {
            tokio::time::timeout(
                timeout,
                reconcile_region_tree(cluster_id, pd_client, keyspace_id, timeout),
            )
            .await
        })
        .map_err(|_| {
            Error::BackupError(format!(
                "timed out reconciling committed-log Region tree for keyspace {keyspace_id}"
            ))
        })?;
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

async fn reconcile_region_tree(
    cluster_id: u64,
    pd_client: &dyn PdClient,
    keyspace_id: u32,
    timeout: Duration,
) -> Vec<RegionExport> {
    let (keyspace_start, keyspace_end) = keyspace_region_range(keyspace_id);
    let mut candidates = Vec::new();
    let mut missing_ranges = vec![(keyspace_start.clone(), keyspace_end.clone())];
    loop {
        let regions = match scan_keyspace_regions(pd_client, keyspace_id).await {
            Ok(regions) => regions
                .into_iter()
                .filter(|(region, _)| region_overlaps_ranges(region, &missing_ranges))
                .collect::<Vec<_>>(),
            Err(err) => {
                warn!("failed to scan committed-log backup Region tree";
                    "keyspace_id" => keyspace_id, "err" => ?err);
                tokio::time::sleep(REGION_RECONCILE_INTERVAL).await;
                continue;
            }
        };
        let requested = regions
            .iter()
            .map(|(region, _)| (region.get_id(), region.clone()))
            .collect::<HashMap<_, _>>();
        for export in request_region_exports(cluster_id, pd_client, regions, timeout).await {
            let Some(region) = requested.get(&export.region_id) else {
                warn!("TiKV returned an unrequested committed-log Region";
                    "region_id" => export.region_id);
                continue;
            };
            if !region_export_matches_region(&export, region) {
                warn!("TiKV returned mismatched committed-log Region state";
                    "region_id" => export.region_id,
                    "expected_version" => region.get_region_epoch().get_version(),
                    "actual_version" => export.epoch_version);
                continue;
            }
            insert_region_export_candidate(&mut candidates, export);
        }

        if let Some(states) = select_region_tree(candidates.clone(), &keyspace_start, &keyspace_end)
        {
            return states;
        }
        missing_ranges = missing_region_ranges(&candidates, &keyspace_start, &keyspace_end);
        tokio::time::sleep(REGION_RECONCILE_INTERVAL).await;
    }
}

async fn request_region_exports(
    cluster_id: u64,
    pd_client: &dyn PdClient,
    regions: Vec<(metapb::Region, metapb::Peer)>,
    timeout: Duration,
) -> Vec<RegionExport> {
    let mut regions_by_store = HashMap::<u64, Vec<CommittedLogBackupRegion>>::new();
    for (region, leader) in regions {
        regions_by_store
            .entry(leader.get_store_id())
            .or_default()
            .push(CommittedLogBackupRegion::from_region(&region));
    }
    let concurrency = regions_by_store.len().max(1);
    let security_mgr = pd_client.get_security_mgr();
    let results = stream::iter(regions_by_store)
        .map(|(store_id, regions)| {
            let security_mgr = &security_mgr;
            async move {
                let result = match pd_client.get_store_async(store_id).await {
                    Ok(store) => {
                        backup_store(cluster_id, &store, security_mgr, regions, timeout).await
                    }
                    Err(err) => Err(err.into()),
                };
                (store_id, result)
            }
        })
        .buffer_unordered(concurrency)
        .collect::<Vec<_>>()
        .await;

    let mut states = Vec::new();
    for (store_id, result) in results {
        match result {
            Ok(store_states) => states.extend(store_states),
            Err(err) => warn!("committed-log backup store failed";
                "store" => store_id, "err" => ?err),
        }
    }
    states
}

async fn backup_store(
    cluster_id: u64,
    store: &Store,
    security_mgr: &SecurityManager,
    regions: Vec<CommittedLogBackupRegion>,
    timeout: Duration,
) -> Result<Vec<RegionExport>> {
    let uri = security_mgr
        .build_uri(format!("{}/committed-log/backup", &store.status_address))
        .unwrap();
    let backup_request = CommittedLogBackupRequest {
        cluster_id,
        regions,
    };
    let req = Request::post(uri.clone())
        .body(Body::from(serde_json::to_vec(&backup_request).unwrap()))
        .unwrap();
    let client = security_mgr.http_client(hyper::Client::builder())?;
    let (_, resp) = send_request_to_store(req, store, &client, timeout).await?;
    let mut meta = CommittedLogBackupMeta::new();
    meta.merge_from_bytes(&resp).unwrap();
    Ok(meta.take_regions().into_vec())
}

fn region_export_matches_region(export: &RegionExport, region: &metapb::Region) -> bool {
    export.region_id == region.get_id()
        && export.epoch_version == region.get_region_epoch().get_version()
        && export.start_key == region.get_start_key()
        && export.end_key == region.get_end_key()
}

fn insert_region_export_candidate(candidates: &mut Vec<RegionExport>, export: RegionExport) {
    if let Some(existing) = candidates.iter_mut().find(|candidate| {
        candidate.region_id == export.region_id
            && candidate.epoch_version == export.epoch_version
            && candidate.start_key == export.start_key
            && candidate.end_key == export.end_key
    }) {
        if export.get_state().exported_index >= existing.get_state().exported_index {
            *existing = export;
        }
        return;
    }

    candidates.retain(|candidate| {
        candidate.end_key <= export.start_key || export.end_key <= candidate.start_key
    });
    candidates.push(export);
}

fn missing_region_ranges(
    candidates: &[RegionExport],
    keyspace_start: &[u8],
    keyspace_end: &[u8],
) -> Vec<(Vec<u8>, Vec<u8>)> {
    let mut ranges = candidates
        .iter()
        .filter(|candidate| {
            candidate.start_key.as_slice() >= keyspace_start
                && candidate.end_key.as_slice() <= keyspace_end
                && candidate.start_key < candidate.end_key
        })
        .map(|candidate| (candidate.start_key.as_slice(), candidate.end_key.as_slice()))
        .collect::<Vec<_>>();
    ranges.sort_unstable();

    let mut missing = Vec::new();
    let mut covered_end = keyspace_start.to_vec();
    for (start, end) in ranges {
        if end <= covered_end.as_slice() {
            continue;
        }
        if start > covered_end.as_slice() {
            missing.push((covered_end, start.to_vec()));
        }
        covered_end = end.to_vec();
        if covered_end.as_slice() >= keyspace_end {
            return missing;
        }
    }
    if covered_end.as_slice() < keyspace_end {
        missing.push((covered_end, keyspace_end.to_vec()));
    }
    missing
}

fn region_overlaps_ranges(region: &metapb::Region, ranges: &[(Vec<u8>, Vec<u8>)]) -> bool {
    ranges.iter().any(|(start, end)| {
        region.get_start_key() < end.as_slice() && start.as_slice() < region.get_end_key()
    })
}

fn select_region_tree(
    mut candidates: Vec<RegionExport>,
    keyspace_start: &[u8],
    keyspace_end: &[u8],
) -> Option<Vec<RegionExport>> {
    candidates.retain(|candidate| {
        candidate.start_key.as_slice() >= keyspace_start
            && candidate.end_key.as_slice() <= keyspace_end
            && candidate.start_key < candidate.end_key
    });
    candidates.sort_by(|left, right| {
        left.start_key
            .cmp(&right.start_key)
            .then_with(|| right.epoch_version.cmp(&left.epoch_version))
            .then_with(|| {
                right
                    .get_state()
                    .exported_index
                    .cmp(&left.get_state().exported_index)
            })
            .then_with(|| {
                right
                    .get_state()
                    .get_baseline()
                    .index
                    .cmp(&left.get_state().get_baseline().index)
            })
            .then_with(|| left.region_id.cmp(&right.region_id))
    });

    let mut path = Vec::<RegionExport>::new();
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

struct ReplayRegion {
    target: RegionExportState,
    baseline: CommittedLogBaselineShard,
}

impl ReplayRegion {
    fn new(mut export: RegionExport) -> Result<Self> {
        let region_id = export.region_id;
        if !export.has_state() {
            return Err(committed_log_error(format!(
                "region {region_id} has no export state"
            )));
        }
        let target = export.take_state();
        if !target.has_baseline() {
            return Err(committed_log_error(format!(
                "region {region_id} has no baseline"
            )));
        }
        let baseline = target.get_baseline().clone();
        if baseline.index > target.exported_index {
            return Err(committed_log_error(format!(
                "region {region_id} has a mismatched baseline"
            )));
        }
        let baseline = Self::load_baseline(&baseline)?;
        if !region_export_matches_region(&export, &baseline.region) {
            return Err(committed_log_error(format!(
                "region {region_id} has mismatched backup metadata"
            )));
        }
        if target.get_baseline().index < target.exported_index
            && (target.base_segment_id == 0 || target.end_segment_id < target.base_segment_id)
        {
            return Err(committed_log_error(format!(
                "region {} has no segment for indexes {} through {}",
                region_id,
                target.get_baseline().index.saturating_add(1),
                target.exported_index
            )));
        }
        Ok(Self { target, baseline })
    }

    fn load_baseline(baseline: &RaftLogBaseline) -> Result<CommittedLogBaselineShard> {
        let (region, change_set) = decode_snap_data(&baseline.snapshot_data)
            .map_err(|err| committed_log_error(format!("invalid baseline snapshot: {err}")))?;
        let mut meta = ShardMeta::new(COMMITTED_LOG_SHARD_META_ENGINE_ID, &change_set);

        // The exporter waits for an initial-flushed shard and archives its complete
        // current snapshot. Its lineage parent is only needed to reconstruct an
        // unflushed child in the source engine. Keeping that parent in the synthetic
        // restore shard would make recovery look for historical epoch state that is
        // outside this region's self-contained baseline.
        meta.parent = None;
        Ok(CommittedLogBaselineShard {
            region,
            change_set: meta.to_change_set(),
        })
    }
}

struct SegmentReplayPlan {
    regions: HashMap<u64, ReplayRegion>,
}

impl SegmentReplayPlan {
    fn new(meta: &CommittedLogBackupMeta) -> Result<Self> {
        let mut regions = HashMap::with_capacity(meta.regions.len());
        for export in meta.regions.iter().cloned() {
            let region_id = export.region_id;
            let replay = ReplayRegion::new(export)?;
            regions.insert(region_id, replay);
        }
        Ok(Self { regions })
    }

    fn baselines(&self) -> impl Iterator<Item = &CommittedLogBaselineShard> {
        self.regions.values().map(|region| &region.baseline)
    }

    fn shards_need_flush(&self) -> Vec<u64> {
        self.regions
            .values()
            .filter(|region| region.target.get_baseline().index < region.target.exported_index)
            .map(|region| region.baseline.region.id)
            .collect()
    }

    fn start(self, engine: kvengine::Engine) -> Result<SegmentReplay> {
        let engine_id = engine.get_engine_id();
        let mut targets = Vec::with_capacity(self.regions.len());
        let mut segment_ranges = HashMap::with_capacity(self.regions.len());
        for (region_id, region) in self.regions {
            let shard_ver = region.baseline.region.get_region_epoch().version;
            let shard = engine.get_shard_with_ver(region_id, shard_ver)?;
            let meta = ShardMeta::new(engine_id, &region.baseline.change_set);
            let mut region_meta = region.baseline.region;
            let mut peer = metapb::Peer::default();
            peer.set_id(region_id);
            peer.set_store_id(engine_id);
            region_meta.set_peers(vec![peer].into());
            targets.push(CommittedLogReplayTarget::new(
                region_meta,
                shard,
                meta,
                region.target.exported_index,
            ));
            segment_ranges.insert(
                region_id,
                SegmentRange {
                    start: region.target.base_segment_id,
                    end: region.target.end_segment_id,
                },
            );
        }
        let replayer = CommittedLogReplayer::new(engine, targets)?;
        Ok(SegmentReplay {
            segment_ranges,
            replayer,
        })
    }
}

struct SegmentRange {
    start: u64,
    end: u64,
}

struct SegmentReplay {
    segment_ranges: HashMap<u64, SegmentRange>,
    replayer: CommittedLogReplayer,
}

impl SegmentReplay {
    fn replay_entries(&mut self, segment_id: u64, entries: &[RaftEntryRecord]) -> Result<()> {
        for record in entries {
            let Some(segment_range) = self.segment_ranges.get(&record.region_id) else {
                continue;
            };
            if segment_id < segment_range.start || segment_id > segment_range.end {
                continue;
            }
            let entry = restore_entry(record);
            self.replayer.replay_entry(record.region_id, &entry)?;
        }
        Ok(())
    }

    fn region_progress(&self) -> (u64, u64) {
        self.replayer.region_progress()
    }

    fn finish(self) -> Result<Vec<kvenginepb::ChangeSet>> {
        Ok(self.replayer.finish()?)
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
    meta: &CommittedLogBackupMeta,
    mut replay: SegmentReplay,
    mut report_progress: impl FnMut(u64, u64),
) -> Result<Vec<kvenginepb::ChangeSet>> {
    let cluster_id = meta.cluster_id;
    let minimum_segment_id = meta
        .regions
        .iter()
        .map(|region| region.get_state().base_segment_id)
        .filter(|segment_id| *segment_id != 0)
        .min()
        .unwrap_or_default();
    let maximum_segment_id = meta
        .regions
        .iter()
        .map(|region| region.get_state().end_segment_id)
        .max()
        .unwrap();
    let keyspace_id =
        ApiV2::get_u32_keyspace_id_by_key(&meta.regions[0].start_key).unwrap_or_default();
    let (mut completed_regions, total_regions) = replay.region_progress();
    report_progress(completed_regions, total_regions);
    if completed_regions == total_regions {
        return replay.finish();
    }
    let mut start_after = format!(
        "{:016x}.{}",
        minimum_segment_id - 1,
        FileType::RaftLogSegment.suffix()
    );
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
            let data = dfs.get_runtime().block_on(dfs.get_object(
                object.key.clone(),
                object.key.clone(),
                GetObjectOptions::default(),
            ))?;
            NATIVE_BR_COMMITTED_LOG_SEGMENT_PHYSICAL_BYTES.observe(data.len() as f64);
            let mut segment = decode_segment(&data)
                .map_err(|err| committed_log_error(format!("invalid segment: {err}")))?;
            if segment.cluster_id != cluster_id {
                return Err(committed_log_error(format!(
                    "segment {} belongs to cluster {}, expected {}",
                    segment_id, segment.cluster_id, cluster_id
                )));
            }
            segment.segment_id = segment_id;
            for data_file in segment
                .segment_data
                .iter()
                .filter(|data| data.keyspace_id == keyspace_id)
                .flat_map(|data| &data.data_files)
            {
                let key = dfs.file_key(data_file.id, FileType::RaftLogSegmentData);
                let data = dfs.get_runtime().block_on(dfs.get_object(
                    key.clone(),
                    key,
                    GetObjectOptions::default(),
                ))?;
                NATIVE_BR_COMMITTED_LOG_SEGMENT_PHYSICAL_BYTES.observe(data.len() as f64);
                let data_segment = decode_segment_data_file(&data, data_file.compression_type)
                    .map_err(|err| {
                        committed_log_error(format!(
                            "invalid segment data file {}: {err}",
                            data_file.id
                        ))
                    })?;
                if data_segment.cluster_id != cluster_id {
                    return Err(committed_log_error(format!(
                        "invalid segment data file {} contents",
                        data_file.id
                    )));
                }
                replay.replay_entries(segment_id, &data_segment.entries)?;
            }
            let (current_completed, _) = replay.region_progress();
            if current_completed != completed_regions {
                completed_regions = current_completed;
                report_progress(completed_regions, total_regions);
            }
            if segment_id == maximum_segment_id {
                return replay.finish();
            }
        }
        let Some(next) = next_start_after else {
            return replay.finish();
        };
        start_after = next;
    }
}

/// Builds a self-contained committed-log backup meta from the durable
/// candidates returned by store backup RPCs.
///
/// The selected regions form one exact, gap-free path across the keyspace. A
/// transiently incomplete split or merge therefore fails the build and can be
/// retried without publishing partial metadata.
pub(crate) fn build_committed_log_backup_meta(
    candidates: Vec<RegionExport>,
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
    for export in selected {
        meta.regions.push(export);
    }
    Ok(meta)
}

/// Builds and publishes one self-contained committed-log backup meta.
pub(crate) async fn publish_committed_log_backup_meta(
    dfs: &dyn Dfs,
    cluster_id: u64,
    backup_ts: u64,
    candidates: Vec<RegionExport>,
    keyspace_id: u32,
) -> Result<String> {
    let meta = build_committed_log_backup_meta(candidates, cluster_id, backup_ts, keyspace_id)?;
    let first_region = &meta.regions[0];
    let first_state = first_region.get_state();
    let mut min_base_segment_id = first_state.base_segment_id;
    let mut max_end_segment_id = first_state.end_segment_id;
    let mut min_exported_index = first_state.exported_index;
    let mut max_exported_index = first_state.exported_index;
    for region in meta.regions.iter().skip(1) {
        let state = region.get_state();
        min_base_segment_id = min_base_segment_id.min(state.base_segment_id);
        max_end_segment_id = max_end_segment_id.max(state.end_segment_id);
        min_exported_index = min_exported_index.min(state.exported_index);
        max_exported_index = max_exported_index.max(state.exported_index);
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
    pub limiter: Option<Arc<ThroughputLimiter>>,
}

/// Restores one keyspace from a self-contained committed-log backup meta.
///
/// Segment replay applies directly to the restore-side KVEngine. The remaining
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
    let backup_ts = backup_meta.backup_ts;
    let replay_plan = SegmentReplayPlan::new(&backup_meta)?;
    let txn_chunk_ids = backup_meta
        .regions
        .iter()
        .flat_map(|region| region.get_state().dependency_objects.iter())
        .filter(|dependency| dependency.file_type == FileType::TxnChunk as u32)
        .map(|dependency| dependency.file_id)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let shards_need_flush = replay_plan.shards_need_flush();

    // Baseline initialization is the first part of direct replay. Keep the
    // externally visible replay/extract step order monotonic.
    reporter.report_step(RestoreStep::ReplayCommittedLog);
    let mut cluster = BackupCluster::of_committed_log_baselines(
        backup_meta.cluster_id,
        keyspace_id,
        replay_plan.baselines(),
        txn_chunk_ids,
        working_path,
        context.pd_client,
        context.pd_control,
        context.dfs.clone(),
        context.config.clone(),
        target_keyspace_id,
        backup_ts,
        context.master_key,
    )?;

    cluster.add_shards_need_flush(&shards_need_flush);
    let replay = replay_plan.start(cluster.get_kvengine())?;
    let replayed_change_sets = replay_listed_segments(
        context.dfs.as_ref(),
        &backup_meta,
        replay,
        |finished, total| {
            reporter.report_step_progress(
                RestoreStep::ReplayCommittedLog,
                crate::restore_keyspace::RestoreStepProgress::Regions { total, finished },
            );
        },
    )?;
    cluster.apply_replayed_change_sets(replayed_change_sets);
    reporter.report_step(RestoreStep::ExtractBackupShards);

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
    use rfstore::store::{TERM_KEY, peer_storage::encode_snap_data};

    use super::*;

    fn candidate(
        region_id: u64,
        start_key: Vec<u8>,
        end_key: Vec<u8>,
        epoch_version: u64,
        exported_index: u64,
    ) -> RegionExport {
        let mut state = RegionExportState::new();
        state.base_segment_id = region_id;
        state.end_segment_id = region_id;
        state.exported_index = exported_index;
        let mut baseline = rfenginepb::RaftLogBaseline::new();
        baseline.index = exported_index;
        state.set_baseline(baseline);
        let mut export = RegionExport::new();
        export.region_id = region_id;
        export.epoch_version = epoch_version;
        export.start_key = start_key;
        export.end_key = end_key;
        export.set_state(state);
        export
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
                .map(|export| export.region_id)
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

    #[test]
    fn test_retry_selects_pd_regions_overlapping_missing_ranges() {
        let candidates = vec![
            candidate(1, b"a".to_vec(), b"m".to_vec(), 10, 10),
            candidate(2, b"n".to_vec(), b"z".to_vec(), 10, 10),
        ];
        let missing = missing_region_ranges(&candidates, b"a", b"z");
        assert_eq!(missing, vec![(b"m".to_vec(), b"n".to_vec())]);

        let mut merged = metapb::Region::default();
        merged.start_key = b"a".to_vec();
        merged.end_key = b"z".to_vec();
        assert!(region_overlaps_ranges(&merged, &missing));

        let mut completed_left = metapb::Region::default();
        completed_left.start_key = b"a".to_vec();
        completed_left.end_key = b"m".to_vec();
        assert!(!region_overlaps_ranges(&completed_left, &missing));
    }

    #[test]
    fn test_new_topology_replaces_only_overlapping_candidates() {
        let mut candidates = vec![
            candidate(1, b"a".to_vec(), b"m".to_vec(), 10, 10),
            candidate(2, b"m".to_vec(), b"z".to_vec(), 10, 10),
        ];
        insert_region_export_candidate(
            &mut candidates,
            candidate(3, b"a".to_vec(), b"f".to_vec(), 20, 20),
        );

        assert_eq!(
            missing_region_ranges(&candidates, b"a", b"z"),
            vec![(b"f".to_vec(), b"m".to_vec())]
        );
        assert_eq!(
            candidates
                .iter()
                .map(|candidate| candidate.region_id)
                .collect::<BTreeSet<_>>(),
            BTreeSet::from([2, 3])
        );
    }

    #[test]
    fn test_replace_equal_index_candidate_with_latest_state() {
        let mut candidates = vec![candidate(1, b"a".to_vec(), b"z".to_vec(), 10, 10)];
        let mut replacement = candidate(1, b"a".to_vec(), b"z".to_vec(), 10, 10);
        replacement.mut_state().base_segment_id = 100;
        insert_region_export_candidate(&mut candidates, replacement);
        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].get_state().base_segment_id, 100);
    }

    fn replay_fixture(exported_index: u64) -> CommittedLogBackupMeta {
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
        shard_meta.engine_id = COMMITTED_LOG_SHARD_META_ENGINE_ID;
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
        baseline.index = baseline_index;
        baseline.snapshot_data = snapshot_data.to_vec();

        let mut region_state = RegionExportState::new();
        region_state.base_segment_id = 10;
        region_state.end_segment_id = 12;
        region_state.exported_index = exported_index;
        region_state.set_baseline(baseline);
        let mut export = RegionExport::new();
        export.region_id = region_id;
        export.epoch_version = epoch_version;
        export.start_key = start_key;
        export.end_key = end_key;
        export.set_state(region_state);
        let mut backup_meta = CommittedLogBackupMeta::new();
        backup_meta.cluster_id = 1;
        backup_meta.regions.push(export);
        backup_meta
    }

    #[test]
    fn test_replay_plan_clears_parent_and_marks_delta_for_flush() {
        let meta = replay_fixture(8);
        let plan = SegmentReplayPlan::new(&meta).unwrap();
        let baseline = &plan.regions.get(&7).unwrap().baseline.change_set;
        assert_eq!(baseline.get_snapshot().get_data_sequence(), 5);
        assert!(!baseline.has_parent());
        assert_eq!(plan.shards_need_flush(), vec![7]);
    }

    #[test]
    fn test_replay_plan_accepts_baseline_only_region() {
        let mut meta = replay_fixture(5);
        meta.mut_regions()[0].mut_state().base_segment_id = 0;
        meta.mut_regions()[0].mut_state().end_segment_id = 0;
        let plan = SegmentReplayPlan::new(&meta).unwrap();
        assert!(plan.shards_need_flush().is_empty());
    }
}
