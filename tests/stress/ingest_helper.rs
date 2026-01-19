// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Helper for SST write and ingest operations.
//!
//! Encapsulates HTTP client logic for the two-step ingest process:
//! 1. write_sst - Build SST file via tikv_worker
//! 2. ingest_sst - Ingest SST into kvengine via tikv-server

use std::{thread, time::Duration};

use anyhow::{Context, Result};
use bytes::{BufMut, BytesMut};
use cloud_server::status_server::SstMeta;
use http::{Method, Request, StatusCode};
use hyper::{Body, Client};
use kvproto::errorpb;
use pd_client::PdClient;
use protobuf::Message;
use serde_json::{json, Value as JsonValue};
use test_cloud_server::ServerCluster;

const INGEST_RETRY_LIMIT: usize = 3;
const INGEST_RETRY_BACKOFF: Duration = Duration::from_millis(100);

fn parse_error_body(body: &[u8]) -> (Option<errorpb::Error>, String) {
    if body.is_empty() {
        return (None, "<empty>".to_string());
    }
    let mut errpb = errorpb::Error::default();
    if errpb.merge_from_bytes(body).is_ok() {
        let message = if errpb.get_message().is_empty() {
            format!("{:?}", errpb)
        } else {
            errpb.get_message().to_string()
        };
        return (Some(errpb), message);
    }
    if let Ok(text) = std::str::from_utf8(body) {
        return (None, text.to_string());
    }
    (None, format!("{:?}", body))
}

fn ingest_should_retry(
    status: StatusCode,
    errpb: Option<&errorpb::Error>,
    message: &str,
) -> bool {
    if status == StatusCode::NOT_FOUND {
        return true;
    }
    if status != StatusCode::INTERNAL_SERVER_ERROR {
        return false;
    }
    if let Some(err) = errpb {
        return err.has_not_leader() || err.has_epoch_not_match() || err.has_region_not_found();
    }
    message.contains("not leader")
        || message.contains("epoch not match")
        || message.contains("region not found")
}

/// Write SST file via tikv_worker /write_sst endpoint.
///
/// Encodes keys/values in format: key_len(2) + key + val_len(4) + value
/// Returns SstMeta for ingestion.
pub fn write_sst(cluster: &ServerCluster, keys: &[Vec<u8>], values: &[Vec<u8>]) -> Result<SstMeta> {
    info!("write_sst: starting"; "key_count" => keys.len());
    let pd_client = cluster.get_pd_client();
    info!("write_sst: got pd_client");
    let dfs = cluster.get_dfs().context("DFS not available")?;
    info!("write_sst: got dfs");
    let runtime = dfs.get_runtime();
    let cluster_id = pd_client.get_cluster_id().unwrap();
    info!("write_sst: got cluster_id"; "cluster_id" => cluster_id);

    // Get commit_ts from PD
    info!("write_sst: calling get_tso");
    let commit_ts = runtime.block_on(pd_client.get_tso())?.into_inner();
    info!("write_sst: got commit_ts"; "commit_ts" => commit_ts);

    // Encode data in write_sst format
    info!("write_sst: encoding data");
    let mut body_buf = BytesMut::new();
    for (key, val) in keys.iter().zip(values) {
        body_buf.put_u16_le(key.len() as u16);
        body_buf.put_slice(key);
        body_buf.put_u32_le(val.len() as u32);
        body_buf.put_slice(val);
    }
    let body_bytes = body_buf.freeze();
    info!("write_sst: data encoded"; "body_size" => body_bytes.len());

    // Send write_sst request
    info!("write_sst: getting tikv_worker_endpoints");
    let endpoints = cluster.tikv_worker_endpoints();
    info!("write_sst: got endpoints"; "endpoint_count" => endpoints.len());
    let write_url = format!(
        "http://{}/write_sst?cluster_id={}&commit_ts={}",
        endpoints[0], cluster_id, commit_ts
    );
    info!("write_sst: prepared URL"; "url" => &write_url);

    let http_client = Client::new();
    let req = Request::builder()
        .method(Method::PUT)
        .uri(&write_url)
        .header("Content-Type", "application/octet-stream")
        .body(Body::from(body_bytes))
        .context("failed to build request")?;

    info!("write_sst: sending HTTP request");
    let resp = runtime
        .block_on(http_client.request(req))
        .context("write_sst request failed")?;
    info!("write_sst: got HTTP response"; "status" => resp.status().as_u16());

    if resp.status() != StatusCode::OK {
        return Err(anyhow::anyhow!(
            "write_sst failed: status {}",
            resp.status()
        ));
    }

    // Parse SstMeta from response
    let bytes = runtime
        .block_on(hyper::body::to_bytes(resp.into_body()))
        .context("failed to read response body")?;
    let resp_body: JsonValue =
        serde_json::from_slice(&bytes).context("failed to parse response JSON")?;
    let sst_meta_json = resp_body
        .get("sst_meta")
        .context("missing sst_meta in response")?;
    let sst_meta: SstMeta =
        serde_json::from_value(sst_meta_json.clone()).context("failed to parse SstMeta")?;

    Ok(sst_meta)
}

/// Ingest SST file via tikv-server /ingest_s3 endpoint.
///
/// Uses target_key to locate the region, then sends ingest request.
pub fn ingest_sst(cluster: &ServerCluster, sst_meta: &SstMeta, target_key: &[u8]) -> Result<()> {
    let pd_client = cluster.get_pd_client();
    let dfs = cluster.get_dfs().context("DFS not available")?;
    let runtime = dfs.get_runtime();
    let cluster_id = pd_client.get_cluster_id().unwrap();
    let http_client = Client::new();
    let req_body = json!(sst_meta).to_string();

    for attempt in 1..=INGEST_RETRY_LIMIT {
        let region = pd_client.get_region(target_key)?;
        let region_id = region.get_id();
        let epoch = region.get_region_epoch().clone();

        // Use NODE_ID (1) for single-node stress test
        let node_id = 1u16;
        let status_addr = cluster.status_addr(node_id);

        let ingest_url = format!(
            "http://{}/ingest_s3?cluster_id={}&region_id={}&epoch_version={}",
            status_addr,
            cluster_id,
            region_id,
            epoch.get_version()
        );

        let ingest_req = Request::builder()
            .method(Method::POST)
            .uri(&ingest_url)
            .header("Content-Type", "application/json")
            .body(Body::from(req_body.clone()))
            .context("failed to build ingest request")?;

        let ingest_resp = runtime
            .block_on(http_client.request(ingest_req))
            .context("ingest_s3 request failed")?;

        if ingest_resp.status() == StatusCode::OK {
            return Ok(());
        }

        let status = ingest_resp.status();
        let body = runtime
            .block_on(hyper::body::to_bytes(ingest_resp.into_body()))
            .context("failed to read ingest_s3 response body")?;
        let (errpb, message) = parse_error_body(&body);
        warn!(
            "ingest_s3 failed";
            "status" => status.as_u16(),
            "attempt" => attempt,
            "region_id" => region_id,
            "epoch_version" => epoch.get_version(),
            "error" => message.as_str()
        );

        if attempt < INGEST_RETRY_LIMIT && ingest_should_retry(status, errpb.as_ref(), &message) {
            thread::sleep(INGEST_RETRY_BACKOFF);
            continue;
        }

        return Err(anyhow::anyhow!(
            "ingest_s3 failed: status {} error {}",
            status,
            message
        ));
    }

    Err(anyhow::anyhow!(
        "ingest_s3 failed: retry limit reached"
    ))
}
