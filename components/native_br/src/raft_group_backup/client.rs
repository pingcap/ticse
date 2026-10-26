// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Store backup and export-control operations.

use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use kvengine::dfs::{DFSConfig, new_dfs_from_config};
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
use slog_global::{info, warn};
use tikv_util::{http::HeaderExt, time::Instant};

use super::manifest::publish_backup_meta;
use crate::{
    error::{Error, Result},
    range_request::{RangeOperation, RequestContext, request_keyspace},
};

/// Collects one raft-group backup checkpoint and publishes its manifest.
pub(crate) fn backup(
    dfs_config: DFSConfig,
    timeout: Duration,
    keyspace_id: u32,
    pd_client: &dyn PdClient,
    backup_ts: u64,
) -> Result<String> {
    let begin = Instant::now();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .thread_name("raft-group-backup")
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
    let backup_key = runtime.block_on(publish_backup_meta(
        dfs.as_ref(),
        cluster_id,
        backup_ts,
        candidates,
        keyspace_id,
    ))?;
    info!(
        "raft-group backup cluster_id:{}, keyspace_id:{}, backup_ts:{}, path:{}",
        cluster_id, keyspace_id, backup_ts, backup_key,
    );
    info!("raft-group backup done"; "takes" => ?begin.saturating_elapsed());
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
        ranges: &[(Vec<u8>, Vec<u8>)],
    ) -> Result<Vec<(metapb::Region, RegionExport)>> {
        let response = async {
            let body = request_store(context, store, "/raft-group-backup/backup", ranges).await?;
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
        Ok(successful_regions("backup", store.id, response)?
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
    RotateInitialSnapshots,
}

#[async_trait]
impl RangeOperation for ControlOperation {
    type Output = ();
    async fn request_batch(
        &self,
        context: &RequestContext,
        store: &Store,
        ranges: &[(Vec<u8>, Vec<u8>)],
    ) -> Result<Vec<(metapb::Region, ())>> {
        let (operation, path) = match self {
            Self::Enable => ("enable", "/raft-group-backup/enable"),
            Self::Disable => ("disable", "/raft-group-backup/disable"),
            Self::RotateInitialSnapshots => (
                "rotate_initial_snapshots",
                "/raft-group-backup/rotate-initial-snapshots",
            ),
        };
        let response = async {
            let body = request_store(context, store, path, ranges).await?;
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
        Ok(successful_regions(operation, store.id, response)?
            .into_iter()
            .map(|region| (region, ()))
            .collect())
    }
}

/// Operations log and classify failures before returning successful coverage.
/// Region ID zero denotes a whole-batch failure.
fn successful_regions<T>(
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
    let operation = if enabled {
        ControlOperation::Enable
    } else {
        ControlOperation::Disable
    };
    Ok(request_keyspace(pd, keyspace_id, timeout, &operation)
        .await?
        .into_iter()
        .map(|(region, ())| region.id)
        .collect())
}

/// Rotates initial snapshots across a complete keyspace using durable metadata.
/// Returns the successfully requested Region IDs in range order. Unchanged
/// metadata succeeds without forcing a flush. A timeout may leave a partially
/// rotated range; repeated requests are safe.
pub async fn rotate_initial_snapshots(
    pd: &dyn PdClient,
    keyspace_id: u32,
    timeout: Duration,
) -> Result<Vec<u64>> {
    Ok(request_keyspace(
        pd,
        keyspace_id,
        timeout,
        &ControlOperation::RotateInitialSnapshots,
    )
    .await?
    .into_iter()
    .map(|(region, ())| region.id)
    .collect())
}

// Response interpretation and retries are internal to the operations.
async fn request_store(
    context: &RequestContext,
    store: &Store,
    path: &str,
    ranges: &[(Vec<u8>, Vec<u8>)],
) -> Result<Bytes> {
    let request = exporting::RangeRequest {
        cluster_id: context.cluster_id,
        ranges: ranges.to_vec(),
    };
    let start = Instant::now();
    // TODO: GPT arbitrarily chose this hard-coded retry interval.
    // Change it before merging.
    let retry_delay = Duration::from_millis(200);
    loop {
        let response = context.post(store, path, &request).await?;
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
        warn!("raft-group backup HTTP response failed";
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

#[cfg(test)]
mod tests {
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
            vec![10],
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
}
