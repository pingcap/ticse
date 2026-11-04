// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Store backup and export-control operations.

use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use bytes::Bytes;
use kvengine::dfs::Dfs;
use kvproto::{
    errorpb,
    metapb::{self, Store},
};
use pd_client::PdClient;
use protobuf::Message;
use rfenginepb::{
    RaftGroupBackupResponse, RegionExport, RegionExportResult_oneof_result as ExportResult,
};
use rfstore::store::raft_group_backup::exporting;
use security::{HttpClient, SecurityManager};
use slog_global::{info, warn};
use tikv_util::{http::HeaderExt, time::Instant};

mod range_request;

use self::range_request::RangeOperation;
use super::manifest::publish_backup_meta;
use crate::error::{Error, HttpRequestError, Result};

/// Request budgets and retry policy shared by all Raft-group operations.
#[derive(Clone, Debug)]
pub struct RaftGroupBackupClientConfig {
    /// Overall budget for completing keyspace coverage, including retries.
    pub timeout: Duration,
    /// Budget for one HTTP request, including its response body.
    pub request_timeout: Duration,
    /// Delay between retries of transport failures or incomplete coverage.
    pub retry_interval: Duration,
    /// Maximum retry rounds after the first attempt. Zero disables retries;
    /// `usize::MAX` retries until the overall timeout.
    pub max_retries: usize,
}

impl Default for RaftGroupBackupClientConfig {
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(30),
            request_timeout: Duration::from_secs(15),
            retry_interval: Duration::from_millis(200),
            max_retries: usize::MAX,
        }
    }
}

/// Requests Raft-group backup and export control directly from the cluster.
/// Reuses one authenticated HTTP client across operations and retry rounds.
pub struct RaftGroupBackupClient {
    pd_client: Arc<dyn PdClient>,
    cluster_id: u64,
    security_mgr: Arc<SecurityManager>,
    http_client: HttpClient,
    config: RaftGroupBackupClientConfig,
}

impl RaftGroupBackupClient {
    /// Binds request policy and authentication to the routing PD client.
    pub fn new(pd_client: Arc<dyn PdClient>, config: RaftGroupBackupClientConfig) -> Result<Self> {
        let security_mgr = pd_client.get_security_mgr();
        Ok(Self {
            cluster_id: pd_client.get_cluster_id()?,
            http_client: security_mgr.http_client(hyper::Client::builder())?,
            pd_client,
            security_mgr,
            config,
        })
    }

    /// Collects a complete keyspace checkpoint and publishes its manifest.
    /// The caller owns timestamp selection, backup-name ordering, and GC
    /// protection for continuity between backups. The manifest records the
    /// effective GC boundary observed after capture as `safe_ts`.
    /// The force option refreshes snapshots from durable metadata without
    /// forcing a data flush; already covered snapshot indexes are reused.
    pub async fn backup(
        &self,
        dfs: &dyn Dfs,
        keyspace_id: u32,
        backup_ts: u64,
        force_generate_initial_snapshot: bool,
    ) -> Result<String> {
        let begin = Instant::now();
        let candidates = self
            .request_keyspace(
                keyspace_id,
                &BackupOperation {
                    force_generate_initial_snapshot,
                },
            )
            .await?
            .into_iter()
            .map(|(_, export)| export)
            .collect();
        // Read after capture: even if GC protection expired during an outage,
        // the manifest must not promise history that GC could have removed.
        let gc_states = self.pd_client.get_all_keyspaces_gc_states().await?;
        let safe_ts = backup_safe_ts(&gc_states, keyspace_id)?;
        let backup_key = publish_backup_meta(
            dfs,
            self.cluster_id,
            backup_ts,
            safe_ts,
            candidates,
            keyspace_id,
        )
        .await?;
        info!("raft-group backup done";
            "cluster_id" => self.cluster_id,
            "keyspace_id" => keyspace_id, "backup_ts" => backup_ts,
            "force_generate_initial_snapshot" => force_generate_initial_snapshot,
            "path" => &backup_key, "takes" => ?begin.saturating_elapsed());
        Ok(backup_key)
    }

    /// Enables or disables export and waits for Raft apply across the keyspace.
    /// Returns Region IDs in range order. A timeout may leave partial changes;
    /// repeated requests are safe.
    pub async fn set_export_enabled(&self, keyspace_id: u32, enabled: bool) -> Result<Vec<u64>> {
        let operation = if enabled {
            ControlOperation::Enable
        } else {
            ControlOperation::Disable
        };
        Ok(self
            .request_keyspace(keyspace_id, &operation)
            .await?
            .into_iter()
            .map(|(region, ())| region.id)
            .collect())
    }
}

struct BackupOperation {
    force_generate_initial_snapshot: bool,
}

#[async_trait]
impl RangeOperation for BackupOperation {
    type Output = RegionExport;
    async fn request_batch(
        &self,
        context: &RaftGroupBackupClient,
        store: &Store,
        ranges: &[(Vec<u8>, Vec<u8>)],
    ) -> Result<Vec<(metapb::Region, RegionExport)>> {
        let response = async {
            let body = context
                .request_store(
                    store,
                    "/raft-group-backup/backup",
                    ranges,
                    self.force_generate_initial_snapshot,
                )
                .await?;
            let mut response = RaftGroupBackupResponse::new();
            response
                .merge_from_bytes(&body)
                .map_err(|err| Error::RangeRequestFailed(err.to_string()))?;
            response
                .take_results()
                .into_iter()
                .map(|result| {
                    let output = match result.result {
                        Some(ExportResult::Export(export)) => {
                            if result.region_id != export.region_id {
                                return Err(Error::RangeRequestFailed(
                                    "returned export does not match the result region ID".into(),
                                ));
                            }
                            Ok(export)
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
        Ok(context
            .successful_regions("backup", store.id, response)?
            .into_iter()
            .map(|export| {
                let mut region = metapb::Region::new();
                region.id = export.region_id;
                region.mut_region_epoch().version = export.epoch_version;
                region.start_key = export.start_key.clone();
                region.end_key = export.end_key.clone();
                (region, export)
            })
            .collect())
    }
}

enum ControlOperation {
    Enable,
    Disable,
}

#[async_trait]
impl RangeOperation for ControlOperation {
    type Output = ();
    async fn request_batch(
        &self,
        context: &RaftGroupBackupClient,
        store: &Store,
        ranges: &[(Vec<u8>, Vec<u8>)],
    ) -> Result<Vec<(metapb::Region, ())>> {
        let (operation, path) = match self {
            Self::Enable => ("enable", "/raft-group-backup/enable"),
            Self::Disable => ("disable", "/raft-group-backup/disable"),
        };
        let response = async {
            let body = context.request_store(store, path, ranges, false).await?;
            let results =
                serde_json::from_slice::<Vec<(u64, std::result::Result<Vec<u8>, Vec<u8>>)>>(&body)
                    .map_err(|err| Error::RangeRequestFailed(err.to_string()))?;
            results
                .into_iter()
                .map(|(id, result)| {
                    Ok((
                        id,
                        match result {
                            Ok(bytes) => {
                                let region: metapb::Region = protobuf::parse_from_bytes(&bytes)
                                    .map_err(|err| Error::RangeRequestFailed(err.to_string()))?;
                                if id != region.id {
                                    return Err(Error::RangeRequestFailed(
                                        "returned metadata does not match the result region ID"
                                            .into(),
                                    ));
                                }
                                Ok(region)
                            }
                            Err(error) => Err(decode_region_error(&error)?),
                        },
                    ))
                })
                .collect::<Result<Vec<_>>>()
        }
        .await;
        Ok(context
            .successful_regions(operation, store.id, response)?
            .into_iter()
            .map(|region| (region, ()))
            .collect())
    }
}

impl RaftGroupBackupClient {
    /// Logs failures before returning successful coverage for another round.
    /// Region ID zero denotes a whole-batch failure.
    fn successful_regions<T>(
        &self,
        operation: &str,
        store_id: u64,
        response: Result<Vec<(u64, std::result::Result<T, errorpb::Error>)>>,
    ) -> Result<Vec<T>> {
        let response = match response {
            Ok(response) => response,
            Err(err) => {
                warn!("raft-group backup request failed";
                    "operation" => operation, "store_id" => store_id,
                    "region_id" => 0, "error" => ?err);
                return Err(err);
            }
        };
        let mut successes = Vec::new();
        for (region_id, result) in response {
            match result {
                Ok(output) => successes.push(output),
                Err(err) => {
                    warn!("raft-group backup request failed";
                        "operation" => operation, "store_id" => store_id,
                        "region_id" => region_id, "error" => ?err);
                    if !self.retryable_region_error(&err) {
                        return Err(Error::RangeRequestFailed(format!(
                            "{operation} on store {store_id}, region {region_id}: {err:?}"
                        )));
                    }
                }
            }
        }
        Ok(successes)
    }

    async fn request_store(
        &self,
        store: &Store,
        path: &str,
        ranges: &[(Vec<u8>, Vec<u8>)],
        force_generate_initial_snapshot: bool,
    ) -> Result<Bytes> {
        let request = exporting::RangeRequest {
            cluster_id: self.cluster_id,
            ranges: ranges.to_vec(),
            force_generate_initial_snapshot,
        };
        let uri = self
            .security_mgr
            .build_uri(format!("{}{path}", store.status_address))
            .unwrap();
        let body = serde_json::to_vec(&request).unwrap();
        let send = async {
            let request = http::Request::post(uri.clone())
                .body(hyper::Body::from(body))
                .unwrap();
            let response = self
                .http_client
                .request(request)
                .await
                .map_err(|error| HttpRequestError::Http(uri.to_string(), error))?;
            let (parts, body) = response.into_parts();
            let body = hyper::body::to_bytes(body).await.map_err(|error| {
                HttpRequestError::Http(uri.to_string(), security::HttpClientError::Hyper(error))
            })?;
            Ok::<_, HttpRequestError>(http::Response::from_parts(parts, body))
        };
        let response = tokio::time::timeout(self.config.request_timeout, send)
            .await
            .map_err(|_| {
                HttpRequestError::Timeout(uri.to_string(), self.config.request_timeout)
            })??;
        let status = response.status();
        if status.is_success() {
            return Ok(response.into_body());
        }
        if response.headers().is_content_type_protobuf() {
            return Err(Error::HttpPbError(
                status,
                decode_region_error(response.body())?,
            ));
        }
        Err(Error::HttpError(
            status,
            String::from_utf8_lossy(response.body()).into_owned(),
        ))
    }

    fn retryable_region_error(&self, error: &errorpb::Error) -> bool {
        if self.config.max_retries == 0 {
            return false;
        }
        // Concurrent Store shutdown or leader transfer can surface these
        // transient Raft failures as generic Region errors.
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
            || error.message.contains("oneshot canceled")
            || error.message.contains("raft: proposal dropped")
    }

    fn retryable_error(&self, error: &Error) -> bool {
        match error {
            Error::HttpRequestError(_) => true,
            Error::HttpPbError(_, error) => self.retryable_region_error(error),
            Error::HttpError(status, _) => {
                status.is_server_error()
                    || *status == http::StatusCode::TOO_MANY_REQUESTS
                    || *status == http::StatusCode::REQUEST_TIMEOUT
            }
            _ => false,
        }
    }
}

fn decode_region_error(bytes: &[u8]) -> Result<errorpb::Error> {
    protobuf::parse_from_bytes(bytes).map_err(|error| Error::RangeRequestFailed(error.to_string()))
}

// Match the effective GC boundary used by KVEngine, including keyspaces that
// inherit the cluster-level GC state.
fn backup_safe_ts(states: &txn_types::ClusterGcStates, keyspace: u32) -> Result<u64> {
    let local = states.keyspace_gc_states.get(&keyspace);
    let inherits_global = local.map_or(keyspace == txn_types::DEFAULT_KEYSPACE_ID, |state| {
        !state.is_keyspace_level_gc
    });
    let state = if inherits_global {
        states
            .keyspace_gc_states
            .get(&txn_types::NULL_KEYSPACE_ID)
            .or(local)
    } else {
        local
    };
    state
        .map(|state| state.gc_safe_point.into_inner())
        .ok_or_else(|| {
            Error::RangeRequestFailed(format!("missing GC state for keyspace {keyspace}"))
        })
}

#[cfg(test)]
mod tests {
    use txn_types::{ClusterGcStates, GcState, NULL_KEYSPACE_ID};

    use super::*;

    #[test]
    fn test_backup_safe_ts_uses_effective_gc_boundary() {
        let mut global = GcState::default(NULL_KEYSPACE_ID);
        global.gc_safe_point = 100.into();
        let mut local = GcState::default(42);
        local.gc_safe_point = 200.into();
        let mut states = ClusterGcStates::new(
            [(NULL_KEYSPACE_ID, global), (42, local)]
                .into_iter()
                .collect(),
            Instant::now(),
        );
        assert_eq!(backup_safe_ts(&states, 0).unwrap(), 100);
        assert_eq!(backup_safe_ts(&states, 42).unwrap(), 200);
        states
            .keyspace_gc_states
            .get_mut(&42)
            .unwrap()
            .is_keyspace_level_gc = false;
        assert_eq!(backup_safe_ts(&states, 42).unwrap(), 100);
        backup_safe_ts(&states, 43).unwrap_err();
    }
}
