// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Store backup operations and keyspace coverage.

use std::{
    collections::{BTreeMap, HashSet},
    ops::{
        Bound::{Excluded, Included, Unbounded},
        Range,
    },
    sync::Arc,
    time::Duration,
};

use bytes::Bytes;
use futures::{StreamExt, TryStreamExt, stream::FuturesUnordered};
use kvengine::dfs::Dfs;
use kvproto::{errorpb, metapb::Store};
use pd_client::{PdClient, util::get_all_stores_except_tiflash_async};
use protobuf::Message;
use rfenginepb::{
    RaftLogBackupMeta, RaftLogBackupResponse, RegionMeta,
    RegionMetaResult_oneof_result as RegionResult,
};
use rfstore::store::raft_log_backup::exporting;
use security::{HttpClient, SecurityManager};
use slog_global::{info, warn};
use tikv_util::time::Instant;
use txn_types::TimeStamp;

use super::{BackupMetaRef, BackupStorageExt, EnumerateBackupMetasOptions, keyspace_region_range};
use crate::{
    backup::{BACKUP_TS_TTL_DEFAULT, BACKUP_TS_WAIT_TIMEOUT_DEFAULT},
    error::{Error, Result},
    metrics::{NATIVE_BR_BACKUP_MISSING_COMMIT_RECORD, RAFT_LOG_BACKUP_MANIFEST_CHANGES},
    online_snapshot::OnlineSnapshotBarrier,
    restore_keyspace::RestoreDeadline,
};

/// Request budgets and retry policy shared by all Raft-group operations.
#[derive(Clone, Debug)]
pub struct RaftLogBackupClientConfig {
    /// Overall budget for completing keyspace coverage, including retries.
    pub timeout: Duration,
    /// Budget for receiving a Store's HTTP response; body processing shares
    /// the overall operation timeout.
    pub request_timeout: Duration,
    /// Delay between retries of transport failures or incomplete coverage.
    pub retry_interval: Duration,
    /// Maximum retry rounds after the first attempt. Zero disables retries;
    /// `usize::MAX` retries until the overall timeout.
    pub max_retries: usize,
    /// Checks the cluster-wide commit barrier. Failure flags every captured
    /// Region as potentially missing commit records.
    pub check_backup_ts: bool,
    /// Maximum time each Store waits for old transaction markers to be
    /// released.
    pub backup_ts_wait_timeout: Duration,
    /// Maximum timestamp age of an old marker that is still referenced.
    pub backup_ts_ttl: Duration,
}

impl Default for RaftLogBackupClientConfig {
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(300),
            request_timeout: Duration::from_secs(120),
            retry_interval: Duration::from_secs(1),
            max_retries: usize::MAX,
            check_backup_ts: false,
            backup_ts_wait_timeout: BACKUP_TS_WAIT_TIMEOUT_DEFAULT.0,
            backup_ts_ttl: BACKUP_TS_TTL_DEFAULT.0,
        }
    }
}

/// Captures Raft-log backup checkpoints directly from the cluster.
/// Reuses one authenticated HTTP client across operations and retry rounds.
pub struct RaftLogBackupClient {
    pd_client: Arc<dyn PdClient>,
    dfs: Arc<dyn Dfs>,
    cluster_id: u64,
    security_mgr: Arc<SecurityManager>,
    http_client: HttpClient,
    config: RaftLogBackupClientConfig,
}

impl RaftLogBackupClient {
    /// Binds backup storage, request policy and authentication to the routing
    /// PD client.
    pub fn new(
        pd_client: Arc<dyn PdClient>,
        dfs: Arc<dyn Dfs>,
        config: RaftLogBackupClientConfig,
    ) -> Result<Self> {
        let security_mgr = pd_client.get_security_mgr();
        Ok(Self {
            cluster_id: pd_client.get_cluster_id()?,
            http_client: security_mgr.http_client(hyper::Client::builder())?,
            pd_client,
            dfs,
            security_mgr,
            config,
        })
    }

    /// Removes expired manifests and counts the remaining backups in this
    /// keyspace. Without a retention policy this only lists manifests.
    /// DFS GC owns the underlying snapshots, segments and data files.
    pub async fn gc_manifests(
        &self,
        keyspace_id: u32,
        retention: Option<Duration>,
    ) -> Result<usize> {
        let cutoff = match retention {
            Some(ttl) if !ttl.is_zero() => {
                let now = self.pd_client.get_min_tso().await?;
                Duration::from_millis(now.physical()).saturating_sub(ttl)
            }
            _ => Duration::ZERO,
        };
        let manifests = self
            .dfs
            .enumerate_backup_metas(EnumerateBackupMetasOptions::Keyspace {
                keyspace_id,
                min_ts: 0,
            });
        futures::pin_mut!(manifests);
        let mut retained = 0;
        while let Some(manifest) = manifests.try_next().await? {
            let backup = manifest.value;
            if Duration::from_millis(TimeStamp::new(backup.backup_ts).physical()) >= cutoff {
                retained += 1;
                continue;
            }
            let key = backup.object_key(&self.dfs.get_prefix());
            self.dfs.delete_object(key.clone(), key).await?;
            RAFT_LOG_BACKUP_MANIFEST_CHANGES
                .with_label_values(&["expired"])
                .inc();
        }
        Ok(retained)
    }

    /// Publishes a complete keyspace checkpoint and returns its manifest
    /// reference. The caller selects the backup timestamp and owns GC
    /// protection for continuity between backups. The manifest records the
    /// effective GC boundary observed after capture as `safe_ts`.
    /// The force option republishes every Region's initial snapshot from
    /// durable metadata, even at the same Raft index, without a data flush.
    pub async fn backup(
        &self,
        keyspace_id: u32,
        backup_ts: u64,
        force_generate_initial_snapshot: bool,
    ) -> Result<BackupMetaRef> {
        let begin = Instant::now();
        let regions = self
            .capture_regions(keyspace_id, backup_ts, force_generate_initial_snapshot)
            .await?;
        // Read after capture: even if GC protection expired during an outage,
        // the manifest must not promise history that GC could have removed.
        let safe_ts = self.keyspace_gc_safe_point(keyspace_id).await?;
        let backup = self
            .publish_backup_meta(backup_ts, safe_ts, regions, keyspace_id)
            .await?;
        info!("raft-log backup done";
            "cluster_id" => self.cluster_id,
            "keyspace_id" => keyspace_id, "backup_ts" => backup_ts,
            "force_generate_initial_snapshot" => force_generate_initial_snapshot,
            "takes" => ?begin.saturating_elapsed());
        Ok(backup)
    }

    /// Followers can take leadership after capture, so complete Region coverage
    /// alone cannot prove that every Store fenced commits through backup_ts.
    async fn capture_regions(
        &self,
        keyspace_id: u32,
        backup_ts: u64,
        force_generate_initial_snapshot: bool,
    ) -> Result<Vec<RegionMeta>> {
        let capture = self.load_log_backup_state_for(keyspace_id, force_generate_initial_snapshot);
        if !self.config.check_backup_ts {
            return capture.await;
        }

        let pd = self.pd_client.as_ref();
        let deadline = RestoreDeadline::after(self.config.timeout)?;
        // Both protocols fence commits through an inclusive timestamp. Online
        // snapshot prepare records a Store-wide boundary, independent of any
        // Region or capture. Later snapshots at or below backup_ts can safely
        // reuse it, even if a follower has since become leader.
        let barrier = OnlineSnapshotBarrier::prepare(
            pd,
            &self.security_mgr,
            &self.http_client,
            backup_ts,
            self.config.backup_ts_wait_timeout,
            Some(self.config.backup_ts_ttl),
            deadline,
        )
        .await;
        // A slow barrier must leave the full coverage retry budget available.
        let mut regions = capture.await?;
        let result = match barrier {
            Ok(barrier) => barrier.validate(pd, deadline).await,
            Err(err) => Err(err),
        };
        if let Err(err) = result {
            warn!("raft-log backup could not verify the commit barrier";
                "keyspace_id" => keyspace_id, "backup_ts" => backup_ts, "err" => ?err);
            for region in &mut regions {
                region.has_missing_commit_record = true;
            }
        }
        Ok(regions)
    }

    /// Reads the effective GC boundary, including inherited cluster-level
    /// state.
    pub async fn keyspace_gc_safe_point(&self, keyspace_id: u32) -> Result<u64> {
        let states = self
            .pd_client
            .get_all_keyspaces_gc_states()
            .await?
            .keyspace_gc_states;
        let state = match states.get(&keyspace_id) {
            Some(state) if state.is_keyspace_level_gc => Some(state),
            Some(state) => Some(states.get(&txn_types::NULL_KEYSPACE_ID).unwrap_or(state)),
            None if keyspace_id == txn_types::DEFAULT_KEYSPACE_ID => {
                states.get(&txn_types::NULL_KEYSPACE_ID)
            }
            None => None,
        };
        state
            .map(|state| state.gc_safe_point.into_inner())
            .ok_or_else(|| {
                Error::RangeRequestFailed(format!("missing GC state for keyspace {keyspace_id}"))
            })
    }

    /// Builds and publishes one self-contained raft-log backup meta.
    async fn publish_backup_meta(
        &self,
        backup_ts: u64,
        safe_ts: u64,
        regions: Vec<RegionMeta>,
        keyspace_id: u32,
    ) -> Result<BackupMetaRef> {
        if safe_ts > backup_ts {
            return Err(Error::TsError(safe_ts, backup_ts));
        }
        let mut meta = RaftLogBackupMeta::new();
        meta.version = RaftLogBackupMeta::VERSION;
        meta.cluster_id = self.cluster_id;
        meta.backup_ts = backup_ts;
        meta.safe_ts = safe_ts;
        // Stores allocate segment metadata IDs with get_tso() before replying.
        // A fresh TSO after capture bounds even segments published after backup_ts.
        meta.segment_meta_id_upper_bound = self.pd_client.get_tso().await?.into_inner();
        meta.set_regions(regions.into());

        let first_region = &meta.regions[0];
        let first_state = first_region.get_state();
        let mut min_exported_index = first_state.exported_index;
        let mut max_exported_index = first_state.exported_index;
        for region in meta.regions.iter().skip(1) {
            let state = region.get_state();
            min_exported_index = min_exported_index.min(state.exported_index);
            max_exported_index = max_exported_index.max(state.exported_index);
        }
        let backup = self.dfs.write_backup_meta(keyspace_id, &meta).await?;
        RAFT_LOG_BACKUP_MANIFEST_CHANGES
            .with_label_values(&["published"])
            .inc();
        let missing_commit_count = meta
            .regions
            .iter()
            .filter(|region| region.has_missing_commit_record)
            .count();
        if missing_commit_count > 0 {
            NATIVE_BR_BACKUP_MISSING_COMMIT_RECORD.inc();
            warn!("raft-log backup may have missing commit records";
                "backup" => %backup, "affected_regions" => missing_commit_count);
        }
        info!("published raft-log backup meta";
            "keyspace_id" => keyspace_id,
            "backup_ts" => backup_ts,
            "safe_ts" => safe_ts,
            "selected_region_count" => meta.regions.len(),
            "min_exported_index" => min_exported_index,
            "max_exported_index" => max_exported_index,
            "manifest_size" => meta.get_cached_size());
        Ok(backup)
    }
}

/// Successful, disjoint ranges, ordered by start key.
struct RegionTree<T>(BTreeMap<Bytes, (Bytes, T)>);

impl<T> RegionTree<T> {
    /// Replaces every intersecting range with the new range.
    fn insert(&mut self, range: Range<Bytes>, output: T) {
        // Existing ranges do not overlap, so only the immediate predecessor
        // can overlap while starting before the new range.
        let predecessor = self
            .0
            .range::<[u8], _>((Unbounded, Excluded(range.start.as_ref())))
            .next_back()
            .filter(|(_, (old_end, _))| *old_end > range.start)
            .map(|(key, _)| key.clone());
        let overlap_start = predecessor.as_ref().unwrap_or(&range.start);
        let overlaps = (Included(overlap_start), Excluded(&range.end));
        self.0.extract_if(overlaps, |_, _| true).for_each(drop);
        self.0.insert(range.start, (range.end, output));
    }

    fn missing_ranges(&self, range: &Range<Bytes>) -> Vec<Range<Bytes>> {
        let mut missing = Vec::new();
        let mut covered = &range.start;
        for (range_start, (range_end, _)) in &self.0 {
            if covered < range_start {
                missing.push(covered.clone()..range_start.clone());
            }
            covered = range_end;
        }
        if covered < &range.end {
            missing.push(covered.clone()..range.end.clone());
        }
        missing
    }
}

impl RegionTree<RegionMeta> {
    /// Collects complete coverage and reports every Region ID collision.
    fn into_regions(self, keyspace: u32) -> Result<Vec<RegionMeta>> {
        // Capture: R10 [a,m), missing [m,z).
        // Merge: R20 [m,z) into R10 -> R10 [a,z).
        // Split: R30 [a,m), R10 [m,z).
        // Capture: R10 [m,z).
        // Restore currently requires unique IDs.
        let mut seen = HashSet::with_capacity(self.0.len());
        let duplicates = self
            .0
            .values()
            .filter_map(|(_, region)| (!seen.insert(region.region_id)).then_some(region.region_id))
            .collect::<HashSet<_>>();
        if !duplicates.is_empty() {
            let conflicts = self
                .0
                .values()
                .filter(|(_, region)| duplicates.contains(&region.region_id))
                .map(|(_, region)| {
                    format!(
                        "region={} epoch={} range=[{}, {})",
                        region.region_id,
                        region.epoch_version,
                        hex::encode(&region.start_key),
                        hex::encode(&region.end_key),
                    )
                })
                .collect::<Vec<_>>()
                .join("; ");
            return Err(Error::RangeRequestFailed(format!(
                "duplicate regions in keyspace {keyspace}: {conflicts}"
            )));
        }
        Ok(self.0.into_values().map(|(_, region)| region).collect())
    }
}

impl RaftLogBackupClient {
    /// Loads complete, disjoint keyspace coverage with unique Region IDs,
    /// retaining successful ranges across retries and topology changes.
    async fn load_log_backup_state_for(
        &self,
        keyspace: u32,
        force_generate_initial_snapshot: bool,
    ) -> Result<Vec<RegionMeta>> {
        let (start, end) = keyspace_region_range(keyspace);
        let keyspace_range = Bytes::from(start.into_encoded())..Bytes::from(end.into_encoded());
        // A wrapped keyspace prefix must not look like complete empty coverage.
        if keyspace_range.is_empty() {
            return Err(Error::RangeRequestFailed(format!(
                "keyspace {keyspace} has an empty or reversed range"
            )));
        }
        let config = &self.config;
        let load = async {
            let mut tree = RegionTree(BTreeMap::new());
            let mut missing = vec![keyspace_range.clone()];
            let mut retries = 0;
            loop {
                let stores =
                    get_all_stores_except_tiflash_async(self.pd_client.as_ref(), true).await?;
                let mut requests = stores
                    .iter()
                    .map(|store| {
                        let request = self.backup_range_request(
                            force_generate_initial_snapshot,
                            store,
                            &missing,
                        );
                        async move {
                            tokio::time::timeout(
                                config.request_timeout,
                                self.http_client.request(request?),
                            )
                            .await
                            .map_err(|error| {
                                security::HttpClientError::Timeout(error.to_string())
                            })?
                        }
                    })
                    .collect::<FuturesUnordered<_>>();
                while let Some(response) = requests.next().await {
                    let response = match response {
                        Ok(response) => response,
                        Err(error) => {
                            warn!("raft-log backup request failed"; "error" => ?error);
                            continue;
                        }
                    };
                    Self::handle_response(response, &keyspace_range, &mut tree).await?;
                }
                missing = tree.missing_ranges(&keyspace_range);
                if missing.is_empty() {
                    return tree.into_regions(keyspace);
                }
                if retries >= config.max_retries {
                    return Err(Error::RangeRequestFailed(format!(
                        "keyspace {keyspace} range request incomplete after {retries} retries"
                    )));
                }
                retries += 1;
                tokio::time::sleep(config.retry_interval).await;
            }
        };
        tokio::time::timeout(config.timeout, load)
            .await
            .map_err(|_| {
                Error::RangeRequestFailed(format!("keyspace {keyspace} range request timed out"))
            })?
    }
}

/// Retryable failures yield an empty message so uncovered ranges are retried.
async fn succeed<T: Message>(req: http::Response<hyper::Body>) -> Result<T> {
    let status = req.status();
    if status.is_server_error()
        || status == http::StatusCode::TOO_MANY_REQUESTS
        || status == http::StatusCode::REQUEST_TIMEOUT
    {
        warn!("raft-log backup HTTP request failed"; "status" => %status);
        return Ok(T::new());
    }
    let body = match hyper::body::to_bytes(req.into_body()).await {
        Ok(body) => body,
        Err(error) => {
            warn!("raft-log backup response read failed"; "error" => ?error);
            return Ok(T::new());
        }
    };
    if !status.is_success() {
        return Err(Error::HttpError(
            status,
            String::from_utf8_lossy(&body).into_owned(),
        ));
    }
    protobuf::parse_from_bytes::<T>(&body)
        .map_err(|error| Error::RangeRequestFailed(error.to_string()))
}

impl RaftLogBackupClient {
    /// Builds the Store HTTP request for these backup ranges.
    fn backup_range_request(
        &self,
        force_generate_initial_snapshot: bool,
        store: &Store,
        ranges: &[Range<Bytes>],
    ) -> std::result::Result<http::Request<hyper::Body>, security::HttpClientError> {
        let uri = self
            .security_mgr
            .build_uri(format!("{}/raft-log-backup/backup", store.status_address))?;
        let backup_range = exporting::BackupRange {
            cluster_id: self.cluster_id,
            ranges: ranges
                .iter()
                .map(|range| (range.start.clone(), range.end.clone()))
                .collect(),
            force_generate_initial_snapshot,
        };
        let body = serde_json::to_vec(&backup_range)?;
        Ok(http::Request::post(uri)
            .body(hyper::Body::from(body))
            .unwrap())
    }

    /// Merges complete Region captures from one Store's HTTP response.
    /// Retryable HTTP and preparation failures leave coverage missing.
    async fn handle_response(
        response: http::Response<hyper::Body>,
        keyspace_range: &Range<Bytes>,
        regions: &mut RegionTree<RegionMeta>,
    ) -> Result<()> {
        let response = succeed::<RaftLogBackupResponse>(response).await?;
        for result in response.results.into_iter() {
            match result.result {
                Some(RegionResult::RegionMeta(region)) => {
                    let range = region.start_key.clone()..region.end_key.clone();
                    if range.is_empty()
                        || !keyspace_range.contains(&range.start)
                        || range.end > keyspace_range.end
                    {
                        return Err(Error::RangeRequestFailed(format!(
                            "region {} is outside keyspace range {keyspace_range:?}",
                            region.region_id
                        )));
                    }
                    regions.insert(range, region);
                }
                Some(RegionResult::Error(error)) => {
                    // Preparation failures (missing Peer, epoch change or export
                    // not ready) leave this Region uncovered and must be retried.
                    let error = protobuf::parse_from_bytes::<errorpb::Error>(&error);
                    warn!("raft-log backup Region capture failed";
                        "region_id" => result.region_id, "error" => ?error);
                }
                None => {
                    warn!("raft-log backup Store response is missing a Region result";
                        "region_id" => result.region_id);
                }
            }
        }
        Ok(())
    }
}

#[cfg(feature = "testexport")]
impl RaftLogBackupClient {
    /// Updates a keyspace's export and automatic-backup policy in PD.
    /// A positive interval enables backup; zero disables it, and `None` removes
    /// the setting. Policy consumers observe the update asynchronously.
    pub async fn set_backup_interval(
        &self,
        keyspace_id: u32,
        interval: Option<Duration>,
    ) -> Result<()> {
        use std::collections::HashMap;

        use rfstore::store::raft_log_backup::policy::RAFT_LOG_BACKUP_INTERVAL;
        use tikv_util::config::ReadableDuration;

        self.pd_client
            .patch_keyspace_config(
                keyspace_id,
                HashMap::from([(
                    RAFT_LOG_BACKUP_INTERVAL.to_owned(),
                    interval.map(|duration| ReadableDuration(duration).to_string()),
                )]),
                None,
            )
            .await?;
        Ok(())
    }
}
