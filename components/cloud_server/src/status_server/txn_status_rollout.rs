// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::time::Duration;

use futures::{StreamExt, stream::FuturesUnordered};
use hyper::{Body, Request, Response, StatusCode, Uri, http::uri::PathAndQuery};
use kvengine::{
    CURRENT_COMPACTOR_VERSION, TXN_STATUS_ACTIVATION_V1, TXN_STATUS_FORMAT_CAPABILITY_V1,
    TXN_STATUS_FORMAT_KEY, TXN_STATUS_MIN_COMPACTOR_VERSION, TxnStatusFormatState, new_change_set,
};
use pd_client::util::get_all_stores_except_tiflash_async;
use rfstore::{
    RaftStoreRouter,
    store::{Callback, StoreMsg},
};
use security::{HttpClient, SecurityManager};
use serde::{Deserialize, Serialize};
use tikv_util::future::paired_future_callback;

use super::{StatusContext, StatusServer, json_response, make_response};

const MAX_ACTIVATION_PROPOSALS_IN_FLIGHT: usize = 64;
const READER_CAPABILITY_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
struct TxnStatusReaderCapability {
    format_version: u32,
    compactor_version: u32,
}

impl TxnStatusReaderCapability {
    fn current() -> Self {
        Self::with_compactor_version(CURRENT_COMPACTOR_VERSION)
    }

    fn with_compactor_version(compactor_version: u32) -> Self {
        Self {
            format_version: TXN_STATUS_FORMAT_CAPABILITY_V1,
            compactor_version,
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
struct TxnStatusActivationRequest {
    /// Explicit operator assertion that every Store and remote compactor can
    /// read and preserve the v1 transaction-status format.
    all_readers_support_v1: bool,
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
    pub(super) async fn txn_status_capability_v1(ctx: StatusContext) -> Response<Body> {
        match verify_local_reader_capability(ctx).await {
            Ok(capability) => json_response(StatusCode::OK, &capability),
            Err(err) => make_response(StatusCode::PRECONDITION_FAILED, err),
        }
    }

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
        if !request.all_readers_support_v1 {
            return Ok(make_response(
                StatusCode::PRECONDITION_FAILED,
                "all-readers-support-v1 must be true after Stores and remote compactors are upgraded",
            ));
        }
        if let Err(err) = verify_reader_capabilities(ctx.clone()).await {
            return Ok(make_response(StatusCode::PRECONDITION_FAILED, err));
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

async fn verify_local_reader_capability(
    ctx: StatusContext,
) -> Result<TxnStatusReaderCapability, String> {
    let compactor_version = ctx.kvengine.opts.compaction_request_version;
    let capability = store_reader_capability(compactor_version)?;

    let security_mgr = SecurityManager::new(&ctx.security_config)
        .map_err(|err| format!("create local compactor capability probe client: {err}"))?;
    let client = security_mgr
        .http_client(hyper::Client::builder())
        .map_err(|err| format!("create local compactor capability probe client: {err}"))?;
    verify_remote_compactor_capabilities(&client, ctx.kvengine.comp_client.get_remote_compactors())
        .await?;
    Ok(capability)
}

fn store_reader_capability(compactor_version: u32) -> Result<TxnStatusReaderCapability, String> {
    if compactor_version < TXN_STATUS_MIN_COMPACTOR_VERSION {
        return Err(format!(
            "Store compaction-request-version {compactor_version} is below transaction-status minimum {TXN_STATUS_MIN_COMPACTOR_VERSION}"
        ));
    }
    let capability = TxnStatusReaderCapability::with_compactor_version(compactor_version);
    if capability != TxnStatusReaderCapability::current() {
        return Err(format!(
            "Store reported {capability:?}, expected {:?}",
            TxnStatusReaderCapability::current()
        ));
    }
    Ok(capability)
}

async fn verify_reader_capabilities(ctx: StatusContext) -> Result<(), String> {
    let security_mgr = SecurityManager::new(&ctx.security_config)
        .map_err(|err| format!("create capability probe client: {err}"))?;
    let client = security_mgr
        .http_client(hyper::Client::builder())
        .map_err(|err| format!("create capability probe client: {err}"))?;
    let stores = get_all_stores_except_tiflash_async(ctx.pd_client.as_ref(), true)
        .await
        .map_err(|err| format!("list Stores for capability check: {err}"))?;

    let mut targets = Vec::with_capacity(stores.len());
    for store in stores {
        if store.status_address.is_empty() {
            return Err(format!(
                "Store {} has no status address for transaction-status capability check",
                store.id
            ));
        }
        let uri = security_mgr
            .build_uri(format!("{}/txn-status/capability-v1", store.status_address))
            .map_err(|err| format!("build capability URI for Store {}: {err}", store.id))?;
        targets.push((format!("Store {}", store.id), uri));
    }
    verify_capability_targets(&client, targets).await
}

async fn verify_remote_compactor_capabilities(
    client: &HttpClient,
    remote_urls: Vec<String>,
) -> Result<(), String> {
    let mut targets = Vec::with_capacity(remote_urls.len());
    for remote_url in remote_urls {
        let uri = remote_compactor_capability_uri(&remote_url)?;
        targets.push((format!("remote compactor {remote_url}"), uri));
    }
    verify_capability_targets(client, targets).await
}

async fn verify_capability_targets(
    client: &HttpClient,
    targets: Vec<(String, Uri)>,
) -> Result<(), String> {
    let mut checks = FuturesUnordered::new();
    for (target, uri) in targets {
        let client = client.clone();
        checks.push(async move { verify_reader_capability(&client, &target, uri).await });
    }
    let mut errors = Vec::new();
    while let Some(result) = checks.next().await {
        if let Err(err) = result {
            errors.push(err);
        }
    }
    if errors.is_empty() {
        Ok(())
    } else {
        errors.sort_unstable();
        Err(format!(
            "transaction-status reader capability check failed: {}",
            errors.join("; ")
        ))
    }
}

fn remote_compactor_capability_uri(remote_url: &str) -> Result<Uri, String> {
    let uri = remote_url
        .parse::<Uri>()
        .map_err(|err| format!("parse remote compactor URI {remote_url}: {err}"))?;
    let mut parts = uri.into_parts();
    parts.path_and_query = Some(PathAndQuery::from_static("/txn-status/capability-v1"));
    Uri::from_parts(parts)
        .map_err(|err| format!("build capability URI for remote compactor {remote_url}: {err}"))
}

async fn verify_reader_capability(
    client: &HttpClient,
    target: &str,
    uri: Uri,
) -> Result<(), String> {
    let response = tokio::time::timeout(READER_CAPABILITY_TIMEOUT, client.get(uri.clone()))
        .await
        .map_err(|_| format!("{target} timed out at {uri}"))?
        .map_err(|err| format!("{target} request to {uri} failed: {err}"))?;
    if !response.status().is_success() {
        return Err(format!(
            "{target} returned HTTP {} from {uri}",
            response.status()
        ));
    }
    let body = tokio::time::timeout(
        READER_CAPABILITY_TIMEOUT,
        hyper::body::to_bytes(response.into_body()),
    )
    .await
    .map_err(|_| format!("{target} response body timed out at {uri}"))?
    .map_err(|err| format!("{target} response body from {uri} failed: {err}"))?;
    let actual: TxnStatusReaderCapability = serde_json::from_slice(&body)
        .map_err(|err| format!("{target} returned invalid capability from {uri}: {err}"))?;
    let expected = TxnStatusReaderCapability::current();
    if actual != expected {
        return Err(format!(
            "{target} reported {actual:?}, expected {expected:?}"
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::{convert::Infallible, net::TcpListener, sync::Arc};

    use hyper::{
        Server,
        service::{make_service_fn, service_fn},
    };

    use super::*;

    async fn capability_client() -> HttpClient {
        SecurityManager::default()
            .http_client(hyper::Client::builder())
            .unwrap()
    }

    async fn serve_capability_response(
        status: StatusCode,
        body: impl Into<String>,
    ) -> (Uri, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let address = listener.local_addr().unwrap();
        let body = Arc::new(body.into());
        let server = Server::from_tcp(listener)
            .unwrap()
            .serve(make_service_fn(move |_| {
                let body = body.clone();
                async move {
                    Ok::<_, Infallible>(service_fn(move |_| {
                        let body = body.clone();
                        async move { Ok::<_, Infallible>(make_response(status, body.to_string())) }
                    }))
                }
            }));
        let handle = tokio::spawn(async move {
            server.await.unwrap();
        });
        let uri = format!("http://{address}/txn-status/capability-v1")
            .parse()
            .unwrap();
        (uri, handle)
    }

    #[test]
    fn test_activation_request_requires_explicit_cluster_capability() {
        let request: TxnStatusActivationRequest =
            serde_json::from_slice(br#"{"all-readers-support-v1":true,"keyspace-id":42}"#).unwrap();
        assert!(request.all_readers_support_v1);
        assert_eq!(request.keyspace_id, Some(42));
        serde_json::from_slice::<TxnStatusActivationRequest>(
            br#"{"all-readers-support-v1":true,"unknown":1}"#,
        )
        .unwrap_err();
    }

    #[test]
    fn test_capability_tracks_effective_compaction_request_version() {
        let err = store_reader_capability(TXN_STATUS_MIN_COMPACTOR_VERSION - 1).unwrap_err();
        assert!(err.contains("below transaction-status minimum"));
        assert_eq!(
            store_reader_capability(CURRENT_COMPACTOR_VERSION).unwrap(),
            TxnStatusReaderCapability::current()
        );
        let err = store_reader_capability(CURRENT_COMPACTOR_VERSION + 1).unwrap_err();
        assert!(err.contains("expected"));
    }

    #[test]
    fn test_remote_compactor_capability_uri_replaces_request_path() {
        let uri =
            remote_compactor_capability_uri("https://worker.example:443/compact?tenant=ignored")
                .unwrap();
        assert_eq!(
            uri,
            "https://worker.example:443/txn-status/capability-v1"
                .parse::<Uri>()
                .unwrap()
        );
        remote_compactor_capability_uri("worker.example:443/compact").unwrap_err();
    }

    #[tokio::test]
    async fn test_reader_capability_rejects_old_or_missing_endpoint() {
        let client = capability_client().await;
        let old = serde_json::json!({
            "format-version": 0,
            "compactor-version": CURRENT_COMPACTOR_VERSION,
        })
        .to_string();
        let (old_uri, old_server) = serve_capability_response(StatusCode::OK, old).await;
        let err = verify_reader_capability(&client, "old reader", old_uri)
            .await
            .unwrap_err();
        assert!(err.contains("expected"), "unexpected error: {}", err);
        old_server.abort();

        let (missing_uri, missing_server) =
            serve_capability_response(StatusCode::NOT_FOUND, "not found").await;
        let err = verify_reader_capability(&client, "missing endpoint", missing_uri)
            .await
            .unwrap_err();
        assert!(err.contains("HTTP 404"), "unexpected error: {}", err);
        missing_server.abort();
    }

    #[tokio::test]
    async fn test_each_store_checks_its_own_remote_compactor_set() {
        let client = capability_client().await;
        let current = serde_json::to_string(&TxnStatusReaderCapability::current()).unwrap();
        let old = serde_json::to_string(&TxnStatusReaderCapability::with_compactor_version(
            TXN_STATUS_MIN_COMPACTOR_VERSION - 1,
        ))
        .unwrap();
        let (current_uri, current_server) =
            serve_capability_response(StatusCode::OK, current).await;
        let (old_uri, old_server) = serve_capability_response(StatusCode::OK, old).await;

        verify_remote_compactor_capabilities(&client, vec![current_uri.to_string()])
            .await
            .unwrap();
        let err = verify_remote_compactor_capabilities(
            &client,
            vec![current_uri.to_string(), old_uri.to_string()],
        )
        .await
        .unwrap_err();
        assert!(err.contains("expected"), "unexpected error: {}", err);

        current_server.abort();
        old_server.abort();
    }
}
