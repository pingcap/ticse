// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::{BTreeSet, HashSet},
    fs,
    path::PathBuf,
    sync::Arc,
    time::Duration,
};

use api_version::ApiV2;
use async_trait::async_trait;
use bytes::Bytes;
use cloud_encryption::MasterKey;
use engine_traits::GetObjectOptions;
use kvengine::dfs::{DFSConfig, Dfs, FileType, new_dfs_from_config};
use kvproto::{
    errorpb,
    metapb::{self, Store},
};
use pd_client::{PdClient, pd_control::PdControl};
use protobuf::Message;
use rfenginepb::{
    CommittedLogBackupMeta, CommittedLogBackupResponse, RegionExport,
    RegionExportResult_oneof_result as ExportResult,
};
use rfstore::store::{
    CommittedLogBackupRegion, CommittedLogBackupRequest, CommittedLogControlRequest,
};
use slog_global::{info, warn};
use tempfile::Builder as TempDirBuilder;
use tikv_util::{http::HeaderExt, time::Instant};
use tokio::runtime::Runtime;
use txn_types::Key;

use crate::{
    backup::{IncrementalBackupFile, backup_file_full_path_in},
    error::{Error, Result},
    limiter::ThroughputLimiter,
    range_request::{RangeOperation, RequestContext, request_keyspace},
    restore::RestoreConfig,
    restore_keyspace::{
        BackupCluster, ReportRestoreStepTrait, RestoreStep, RestoredKeyspace,
        resolve_flush_and_restore_cluster,
    },
};

mod replay;
mod segment_trace;
mod source;
mod stats;

use replay::{SegmentReplayPlan, recovery_concurrency};
use source::{list_segments, read_entries};
pub use stats::{CommittedLogStorageStats, collect_committed_log_storage_stats};

pub(crate) const COMMITTED_LOG_BACKUP_DIR: &str = "committed_log_backup";
pub(super) const COMMITTED_LOG_SHARD_META_ENGINE_ID: u64 = 0;

/// Names a manifest by UTC second and keyspace, using 16 uppercase hex digits.
pub(crate) fn backup_name(backup_ts: u64, keyspace_id: u32) -> String {
    let backup_file = IncrementalBackupFile::from_backup_ts(backup_ts);
    let name = backup_file.name().strip_suffix(".meta").unwrap();
    format!("{name}_{keyspace_id:016X}.meta")
}

fn committed_log_backup_file_full_path(prefix: String, name: String) -> String {
    backup_file_full_path_in(prefix, COMMITTED_LOG_BACKUP_DIR, name, None)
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
        .block_on(request_keyspace(
            pd_client,
            keyspace_id,
            timeout,
            &BackupOperation,
        ))?
        .into_iter()
        .map(|(_, export)| export)
        .collect();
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

struct BackupOperation;

#[async_trait]
impl RangeOperation for BackupOperation {
    type Output = RegionExport;
    async fn request_batch(
        &self,
        context: &RequestContext,
        store: &Store,
        regions: &[metapb::Region],
    ) -> Result<Vec<(u64, RegionExport)>> {
        let response = async {
            let body = request_store(
                context,
                store,
                "/committed-log/backup",
                &backup_request(context, regions),
            )
            .await?;
            let mut response = CommittedLogBackupResponse::new();
            response
                .merge_from_bytes(&body)
                .map_err(|err| Error::RangeRequestFailed(err.to_string()))?;
            response
                .take_results()
                .into_iter()
                .map(|result| {
                    let output = match result.result {
                        Some(ExportResult::Export(export)) => {
                            if regions.iter().any(|region| {
                                result.region_id == region.id
                                    && region_export_matches_region(&export, region)
                            }) {
                                Ok(export)
                            } else {
                                Err(rfstore::Error::EpochNotMatch(
                                    "returned export does not match the requested region".into(),
                                    Vec::new(),
                                )
                                .into())
                            }
                        }
                        Some(ExportResult::Error(error)) => Err(decode_region_error(&error)?),
                        None => Err(errorpb::Error {
                            message: "missing region export result".into(),
                            ..Default::default()
                        }),
                    };
                    Ok((result.region_id, output))
                })
                .collect::<Result<Vec<_>>>()
        }
        .await;
        successful_regions("backup", store.id, response)
    }
}

struct ControlOperation {
    enabled: bool,
    generation: u64,
}

#[async_trait]
impl RangeOperation for ControlOperation {
    type Output = ();
    async fn request_batch(
        &self,
        context: &RequestContext,
        store: &Store,
        regions: &[metapb::Region],
    ) -> Result<Vec<(u64, ())>> {
        let operation = if self.enabled { "enable" } else { "disable" };
        let path = if self.enabled {
            "/committed-log/enable"
        } else {
            "/committed-log/disable"
        };
        let response = async {
            let body = request_store(
                context,
                store,
                path,
                &control_request(context, self.generation, regions),
            )
            .await?;
            let results =
                serde_json::from_slice::<Vec<(u64, std::result::Result<(), Vec<u8>>)>>(&body)
                    .map_err(|err| Error::RangeRequestFailed(err.to_string()))?;
            results
                .into_iter()
                .map(|(id, result)| {
                    Ok((
                        id,
                        match result {
                            Ok(()) => Ok(()),
                            Err(error) => Err(decode_region_error(&error)?),
                        },
                    ))
                })
                .collect::<Result<Vec<_>>>()
        }
        .await;
        successful_regions(operation, store.id, response)
    }
}

/// Operations log and classify failures before returning successful coverage.
/// Region ID zero denotes a whole-batch failure.
fn successful_regions<T>(
    operation: &str,
    store_id: u64,
    response: Result<Vec<(u64, std::result::Result<T, errorpb::Error>)>>,
) -> Result<Vec<(u64, T)>> {
    let response = match response {
        Ok(response) => response,
        Err(err) => {
            warn!("committed-log request failed";
                "operation" => operation, "store_id" => store_id,
                "region_id" => 0, "error" => ?err);
            return Err(err);
        }
    };
    let mut successes = Vec::new();
    for (region_id, result) in response {
        match result {
            Ok(output) => successes.push((region_id, output)),
            Err(err) => {
                warn!("committed-log request failed";
                    "operation" => operation, "store_id" => store_id,
                    "region_id" => region_id, "error" => ?err);
                if !retryable_region_error(&err) {
                    return Err(Error::RangeRequestFailed(format!(
                        "{operation} on store {store_id}, region {region_id}: {err:?}"
                    )));
                }
            }
        }
    }
    Ok(successes)
}

/// Enables or disables export for a complete keyspace, waiting for Raft apply.
/// Returns the successfully requested Region IDs in range order.
/// A timeout may leave a partially changed range; repeated requests are safe.
pub async fn set_export_enabled(
    pd: &dyn PdClient,
    keyspace_id: u32,
    enabled: bool,
    timeout: Duration,
) -> Result<Vec<u64>> {
    let generation = pd.get_tso().await?.into_inner();
    let operation = ControlOperation {
        enabled,
        generation,
    };
    Ok(request_keyspace(pd, keyspace_id, timeout, &operation)
        .await?
        .into_iter()
        .map(|(region, ())| region.id)
        .collect())
}

fn control_request(
    context: &RequestContext,
    generation: u64,
    regions: &[metapb::Region],
) -> CommittedLogControlRequest {
    CommittedLogControlRequest {
        cluster_id: context.cluster_id,
        generation,
        regions: regions
            .iter()
            .map(CommittedLogBackupRegion::from_region)
            .collect(),
    }
}

fn backup_request(
    context: &RequestContext,
    regions: &[metapb::Region],
) -> CommittedLogBackupRequest {
    CommittedLogBackupRequest {
        cluster_id: context.cluster_id,
        regions: regions
            .iter()
            .map(CommittedLogBackupRegion::from_region)
            .collect(),
    }
}

// Response interpretation and retries are internal to the operations.
async fn request_store(
    context: &RequestContext,
    store: &Store,
    path: &str,
    request: &impl serde::Serialize,
) -> Result<Bytes> {
    let start = Instant::now();
    let retry_delay = Duration::from_millis(200);
    loop {
        let response = context.post(store, path, request).await?;
        let status = response.status();
        if status.is_success() {
            return Ok(response.into_body());
        }
        let error = if response.headers().is_content_type_protobuf() {
            let mut error = kvproto::errorpb::Error::default();
            error
                .merge_from_bytes(response.body())
                .map_err(|error| Error::RangeRequestFailed(error.to_string()))?;
            Error::HttpPbError(status, error)
        } else {
            Error::HttpError(
                status,
                String::from_utf8_lossy(response.body()).into_owned(),
            )
        };
        warn!("committed-log HTTP response failed";
            "store_id" => store.id, "path" => path, "error" => ?error);
        if !retryable_http_error(&error)
            || context.timeout.saturating_sub(start.saturating_elapsed()) <= retry_delay
        {
            return Err(error);
        }
        tokio::time::sleep(retry_delay).await;
    }
}

fn decode_region_error(bytes: &[u8]) -> Result<errorpb::Error> {
    protobuf::parse_from_bytes(bytes).map_err(|error| Error::RangeRequestFailed(error.to_string()))
}

fn retryable_region_error(error: &errorpb::Error) -> bool {
    error.has_not_leader()
        || error.has_region_not_found()
        || error.has_epoch_not_match()
        || error.has_server_is_busy()
        || error.has_stale_command()
        || error.has_store_not_match()
        || error.has_region_not_initialized()
        || error.has_proposal_in_merging_mode()
        || error.has_read_index_not_ready()
        || error.has_data_is_not_ready()
}

fn retryable_http_error(error: &Error) -> bool {
    match error {
        Error::HttpPbError(_, error) => retryable_region_error(error),
        Error::HttpError(status, _) => {
            status.is_server_error()
                || *status == http::StatusCode::TOO_MANY_REQUESTS
                || *status == http::StatusCode::REQUEST_TIMEOUT
        }
        _ => false,
    }
}

fn region_export_matches_region(export: &RegionExport, region: &metapb::Region) -> bool {
    export.region_id == region.get_id()
        && export.epoch_version == region.get_region_epoch().get_version()
        && export.start_key == region.get_start_key()
        && export.end_key == region.get_end_key()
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

pub(crate) fn keyspace_region_range(keyspace_id: u32) -> (Vec<u8>, Vec<u8>) {
    let (start_key, end_key) = ApiV2::get_keyspace_range_by_id(keyspace_id);
    let encode_bound = |key: &[u8]| {
        Key::from_raw_maybe_unbounded(key)
            .map(Key::into_encoded)
            .unwrap_or_default()
    };
    (encode_bound(&start_key), encode_bound(&end_key))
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
    let key =
        committed_log_backup_file_full_path(dfs.get_prefix(), backup_name(backup_ts, keyspace_id));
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
    let key = committed_log_backup_file_full_path(dfs.get_prefix(), backup_name.to_owned());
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
    let replay = replay_plan.start(cluster.get_kvengine(), recovery_concurrency())?;
    let segment_objects = if replay.requires_entries() {
        context
            .dfs
            .get_runtime()
            .block_on(list_segments(context.dfs.as_ref(), &backup_meta))?
    } else {
        Vec::new()
    };
    let total_segments = segment_objects.len() as u64;
    let replayed_metas = replay.run(
        context.dfs.get_runtime(),
        read_entries(
            context.dfs.clone(),
            backup_meta,
            segment_objects,
            context.config.committed_log_prefetch,
        ),
        total_segments,
        |finished, total| {
            reporter.report_step_progress(
                RestoreStep::ReplayCommittedLog,
                crate::restore_keyspace::RestoreStepProgress::Segments { total, finished },
            );
        },
    )?;
    cluster.set_replayed_shard_metas(replayed_metas);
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
    use rfenginepb::RegionExportState;

    use super::*;

    #[test]
    fn test_operation_classifies_batch_and_region_errors() {
        assert_eq!(
            successful_regions(
                "backup",
                10,
                Ok(vec![
                    (1, Ok(10)),
                    (2, Err(rfstore::Error::RegionNotFound(2, None).into())),
                ])
            )
            .unwrap(),
            vec![(1, 10)],
        );
        assert!(matches!(
            successful_regions::<()>(
                "backup",
                10,
                Err(Error::HttpError(
                    http::StatusCode::SERVICE_UNAVAILABLE,
                    "busy".into(),
                ))
            ),
            Err(Error::HttpError(http::StatusCode::SERVICE_UNAVAILABLE, _))
        ));
        let err = successful_regions::<()>(
            "backup",
            10,
            Ok(vec![(
                2,
                Err(errorpb::Error {
                    message: "Stopped".into(),
                    ..Default::default()
                }),
            )]),
        )
        .unwrap_err();
        assert!(err.to_string().contains("Stopped"));
        assert!(matches!(
            successful_regions::<()>(
                "enable",
                10,
                Err(Error::HttpError(
                    http::StatusCode::BAD_REQUEST,
                    "wrong cluster".into(),
                ))
            ),
            Err(Error::HttpError(http::StatusCode::BAD_REQUEST, _)),
        ));
    }

    #[test]
    fn test_backup_names_separate_keyspaces_at_same_timestamp() {
        for (keyspace_id, expected) in [
            (0, "19700101/000000_0000000000000000.meta"),
            (1, "19700101/000000_0000000000000001.meta"),
            (0xABCD, "19700101/000000_000000000000ABCD.meta"),
            (u32::MAX, "19700101/000000_00000000FFFFFFFF.meta"),
        ] {
            assert_eq!(backup_name(0, keyspace_id), expected);
        }
    }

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
}
