// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use futures::{StreamExt, stream::FuturesUnordered};
use hyper::{Body, Request, Response, StatusCode};
use kvengine::{
    TXN_STATUS_ACTIVATION_V1, TXN_STATUS_FORMAT_KEY, TxnStatusFormatState, new_change_set,
};
use rfstore::{
    RaftStoreRouter,
    store::{Callback, StoreMsg},
};
use serde::{Deserialize, Serialize};
use tikv_util::future::paired_future_callback;

use super::{StatusContext, StatusServer, json_response, make_response};

const MAX_ACTIVATION_PROPOSALS_IN_FLIGHT: usize = 64;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
struct TxnStatusActivationRequest {
    /// Explicit operator assertion that reader support is deployed everywhere.
    all_stores_support_v1: bool,
    /// Omit to activate every keyspace represented on this Store.
    keyspace_id: Option<u32>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "kebab-case")]
struct TxnStatusActivationResult {
    region_id: u64,
    outcome: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "kebab-case")]
struct TxnStatusActivationResponse {
    complete: bool,
    results: Vec<TxnStatusActivationResult>,
}

impl StatusServer {
    pub(super) async fn activate_txn_status_v1(
        req: Request<Body>,
        ctx: StatusContext,
    ) -> hyper::Result<Response<Body>> {
        let body = hyper::body::to_bytes(req.into_body()).await?;
        let request: TxnStatusActivationRequest = match serde_json::from_slice(&body) {
            Ok(request) => request,
            Err(err) => {
                return Ok(make_response(
                    StatusCode::BAD_REQUEST,
                    format!("invalid request body: {err}"),
                ));
            }
        };
        if !request.all_stores_support_v1 {
            return Ok(make_response(
                StatusCode::PRECONDITION_FAILED,
                "all-stores-support-v1 must be true after the reader-first rollout",
            ));
        }

        let mut region_ids = match request.keyspace_id {
            Some(keyspace_id) => match ctx.kvengine.get_keyspace_shards(keyspace_id) {
                Some(shards) => shards
                    .iter()
                    .map(|region_id| *region_id)
                    .collect::<Vec<_>>(),
                None => {
                    return Ok(make_response(
                        StatusCode::NOT_FOUND,
                        format!("keyspace {keyspace_id} has no shards on this Store"),
                    ));
                }
            },
            None => ctx
                .kvengine
                .get_all_shard_id_vers()
                .into_iter()
                .map(|id_ver| id_ver.id)
                .collect(),
        };
        region_ids.sort_unstable();
        region_ids.dedup();

        let mut results = Vec::with_capacity(region_ids.len());
        let mut pending = FuturesUnordered::new();
        for region_id in region_ids {
            let Some(shard) = ctx.kvengine.get_shard(region_id) else {
                results.push(TxnStatusActivationResult {
                    region_id,
                    outcome: "not-found",
                    error: Some("shard disappeared during activation".to_owned()),
                });
                continue;
            };
            match shard.txn_status_format_state() {
                Ok(TxnStatusFormatState::Legacy) => {}
                Ok(TxnStatusFormatState::Active { .. } | TxnStatusFormatState::Drained { .. }) => {
                    results.push(TxnStatusActivationResult {
                        region_id,
                        outcome: "already-active",
                        error: None,
                    });
                    continue;
                }
                Err(err) => {
                    results.push(TxnStatusActivationResult {
                        region_id,
                        outcome: "invalid-state",
                        error: Some(err.to_string()),
                    });
                    continue;
                }
            }

            let mut change_set = new_change_set(shard.id, shard.ver);
            change_set.set_property_key(TXN_STATUS_FORMAT_KEY.to_owned());
            change_set.set_property_value(TXN_STATUS_ACTIVATION_V1.to_vec());
            let (callback, future) = paired_future_callback();
            ctx.router.send_store_msg(StoreMsg::ProposeEngineChangeSet {
                region_id,
                cs: change_set,
                expected_region_epoch: None,
                callback: Callback::write(Box::new(move |response| callback(response))),
            });
            pending.push(async move {
                match future.await {
                    Err(err) => TxnStatusActivationResult {
                        region_id,
                        outcome: "failed",
                        error: Some(format!("raft propose channel error: {err:?}")),
                    },
                    Ok(response) if !response.response.get_header().has_error() => {
                        TxnStatusActivationResult {
                            region_id,
                            outcome: "activated",
                            error: None,
                        }
                    }
                    Ok(response) => {
                        let error = response.response.get_header().get_error();
                        let outcome = if error.has_not_leader() {
                            "not-leader"
                        } else if error.has_region_not_found() {
                            "not-found"
                        } else if error.has_epoch_not_match() {
                            "epoch-changed"
                        } else {
                            "failed"
                        };
                        TxnStatusActivationResult {
                            region_id,
                            outcome,
                            error: Some(error.get_message().to_owned()),
                        }
                    }
                }
            });
            if pending.len() >= MAX_ACTIVATION_PROPOSALS_IN_FLIGHT {
                if let Some(result) = pending.next().await {
                    results.push(result);
                }
            }
        }

        while let Some(result) = pending.next().await {
            results.push(result);
        }
        results.sort_unstable_by_key(|result| result.region_id);
        let complete = results
            .iter()
            .all(|result| matches!(result.outcome, "activated" | "already-active"));

        Ok(json_response(
            StatusCode::OK,
            &TxnStatusActivationResponse { complete, results },
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_activation_request_requires_explicit_cluster_capability() {
        let request: TxnStatusActivationRequest =
            serde_json::from_slice(br#"{"all-stores-support-v1":true,"keyspace-id":42}"#).unwrap();
        assert!(request.all_stores_support_v1);
        assert_eq!(request.keyspace_id, Some(42));
        serde_json::from_slice::<TxnStatusActivationRequest>(
            br#"{"all-stores-support-v1":true,"unknown":1}"#,
        )
        .unwrap_err();
    }
}
