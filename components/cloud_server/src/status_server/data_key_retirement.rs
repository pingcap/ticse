// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{collections::HashMap, str::FromStr, sync::Arc};

use hyper::{Body, Method, Request, Response, StatusCode, header};
use kvengine::{
    DataKeyUsage, ENCRYPTION_META_KEY, RETIRING_DATA_KEY_ID, encode_retiring_data_key_ids,
};
use kvproto::metapb;
use protobuf::Message;
use rfstore::{
    RaftRouter, RaftStoreRouter,
    store::{Callback, StoreMsg},
};
use serde_json::json;
use slog_global::info;
use tikv_util::future::paired_future_callback;

use super::{StatusContext, StatusServer, make_response};

#[derive(Deserialize)]
struct DataKeyRetirementRequest {
    keyspace_id: u32,
    region_id: u64,
    data_key_id: u32,
    request_id: String,
    reason: Option<DataKeyRetirementReason>,
    expected_region_version: u64,
    expected_region_conf_ver: u64,
    action: DataKeyRetirementAction,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
enum DataKeyRetirementAction {
    Start,
    Finalize,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
enum DataKeyRetirementReason {
    Collision,
    Retention,
}

impl StatusServer {
    pub(super) async fn handle_data_key_retirement(
        req: Request<Body>,
        ctx: StatusContext,
    ) -> hyper::Result<Response<Body>> {
        if req.method() == Method::GET {
            let query = req.uri().query().unwrap_or("").to_owned();
            return Ok(Self::data_key_retirement_status(query, ctx).await);
        }

        let body = hyper::body::to_bytes(req.into_body()).await?;
        let request: DataKeyRetirementRequest = match serde_json::from_slice(&body) {
            Ok(request) => request,
            Err(err) => {
                return Ok(make_response(
                    StatusCode::BAD_REQUEST,
                    format!("invalid request body: {err}"),
                ));
            }
        };
        if request.request_id.is_empty() || request.request_id.len() > 128 {
            return Ok(make_response(
                StatusCode::BAD_REQUEST,
                "request_id must contain 1 to 128 bytes",
            ));
        }
        if matches!(request.action, DataKeyRetirementAction::Start) && request.reason.is_none() {
            return Ok(make_response(
                StatusCode::BAD_REQUEST,
                "reason is required when starting a data-key drain",
            ));
        }
        let Some(shard) = ctx.kvengine.get_shard(request.region_id) else {
            return Ok(make_response(
                StatusCode::NOT_FOUND,
                format!("region {} not found", request.region_id),
            ));
        };
        if shard.range.keyspace_id != request.keyspace_id {
            return Ok(make_response(
                StatusCode::BAD_REQUEST,
                format!(
                    "region {} belongs to keyspace {}, not keyspace {}",
                    request.region_id, shard.range.keyspace_id, request.keyspace_id
                ),
            ));
        }

        let response = match request.action {
            DataKeyRetirementAction::Start => {
                Self::start_data_key_retirement(ctx, shard, &request).await
            }
            DataKeyRetirementAction::Finalize => {
                Self::finalize_data_key_retirement(ctx, shard, &request).await
            }
        };
        Ok(response)
    }

    async fn data_key_retirement_status(query: String, ctx: StatusContext) -> Response<Body> {
        let query_pairs: HashMap<_, _> = url::form_urlencoded::parse(query.as_bytes()).collect();
        let Some(region_id) = query_pairs
            .get("region_id")
            .and_then(|value| u64::from_str(value).ok())
        else {
            return make_response(StatusCode::BAD_REQUEST, "invalid region_id");
        };
        let Some(data_key_id) = query_pairs
            .get("data_key_id")
            .and_then(|value| u32::from_str(value).ok())
        else {
            return make_response(StatusCode::BAD_REQUEST, "invalid data_key_id");
        };
        let Some(keyspace_id) = query_pairs
            .get("keyspace_id")
            .and_then(|value| u32::from_str(value).ok())
        else {
            return make_response(StatusCode::BAD_REQUEST, "invalid keyspace_id");
        };
        let Some(shard) = ctx.kvengine.get_shard(region_id) else {
            return make_response(
                StatusCode::NOT_FOUND,
                format!("region {region_id} not found"),
            );
        };
        if shard.range.keyspace_id != keyspace_id {
            return make_response(
                StatusCode::BAD_REQUEST,
                format!(
                    "region {region_id} belongs to keyspace {}, not keyspace {keyspace_id}",
                    shard.range.keyspace_id
                ),
            );
        }
        match ctx
            .kvengine
            .inspect_data_key_usage(region_id, data_key_id)
            .await
        {
            Ok(usage) => Self::usage_response(region_id, data_key_id, None, usage),
            Err(err) => make_response(
                StatusCode::CONFLICT,
                format!("failed to inspect region {region_id}: {err}"),
            ),
        }
    }

    async fn start_data_key_retirement(
        ctx: StatusContext,
        shard: Arc<kvengine::Shard>,
        request: &DataKeyRetirementRequest,
    ) -> Response<Body> {
        let data_key_id = request.data_key_id;
        let Some(reason) = request.reason else {
            return make_response(
                StatusCode::BAD_REQUEST,
                "reason is required when starting a data-key drain",
            );
        };
        let Some(retiring_data_key_ids) = shard.retiring_data_key_ids() else {
            return make_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "region has an invalid data-key retirement property",
            );
        };
        let already_retiring = retiring_data_key_ids.binary_search(&data_key_id).is_ok();
        let meta = match Self::parse_shard_encryption_meta(&shard) {
            Ok(meta) => meta,
            Err(response) => return response,
        };
        if meta.get_current().get_data_key_id() == data_key_id {
            return make_response(
                StatusCode::PRECONDITION_FAILED,
                format!("data key {data_key_id} is still current"),
            );
        }
        let data_key_present = meta.get_data_keys().contains_key(&data_key_id);
        if !data_key_present && !already_retiring {
            return make_response(
                StatusCode::BAD_REQUEST,
                format!("data key {data_key_id} is absent from region metadata"),
            );
        }
        let current_key = match shard.try_get_encryption_key() {
            Ok(Some(key)) => key,
            Ok(None) => {
                return make_response(
                    StatusCode::PRECONDITION_FAILED,
                    "region encryption key is disabled",
                );
            }
            Err(err) => {
                return make_response(
                    StatusCode::SERVICE_UNAVAILABLE,
                    format!("current data key is unavailable: {err}"),
                );
            }
        };
        if data_key_present {
            let historical_header =
                match cloud_encryption::encryption_header_from_data_key_id(data_key_id) {
                    Ok(header) => header,
                    Err(err) => return make_response(StatusCode::BAD_REQUEST, err.to_string()),
                };
            if let Err(err) = current_key.switch_if_header_mismatch(historical_header) {
                return make_response(
                    StatusCode::SERVICE_UNAVAILABLE,
                    format!("retiring data key {data_key_id} is unavailable: {err}"),
                );
            }
        }
        info!(
            "start region data-key retirement";
            "region_id" => shard.id,
            "keyspace_id" => request.keyspace_id,
            "data_key_id" => data_key_id,
            "request_id" => &request.request_id,
            "reason" => ?reason,
        );
        let _pending_fence = shard.begin_data_key_retirement_fence(data_key_id);
        if let Err(response) = Self::propose_property(
            ctx.router.clone(),
            shard.id,
            shard.ver,
            request.expected_region_version,
            request.expected_region_conf_ver,
            RETIRING_DATA_KEY_ID,
            encode_retiring_data_key_ids(&[data_key_id]),
        )
        .await
        {
            return response;
        }

        if !shard.is_data_key_retiring(data_key_id) {
            return make_response(
                StatusCode::CONFLICT,
                "data-key drain was superseded by a concurrent property update",
            );
        }
        match ctx
            .kvengine
            .inspect_data_key_usage(shard.id, data_key_id)
            .await
        {
            Ok(usage) => {
                Self::usage_response(shard.id, data_key_id, Some(&request.request_id), usage)
            }
            Err(err) => make_response(StatusCode::CONFLICT, err.to_string()),
        }
    }

    async fn finalize_data_key_retirement(
        ctx: StatusContext,
        shard: Arc<kvengine::Shard>,
        request: &DataKeyRetirementRequest,
    ) -> Response<Body> {
        let data_key_id = request.data_key_id;
        let Some(retiring_data_key_ids) = shard.retiring_data_key_ids() else {
            return make_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "region has an invalid data-key retirement property",
            );
        };
        if retiring_data_key_ids.binary_search(&data_key_id).is_err() {
            return make_response(
                StatusCode::PRECONDITION_FAILED,
                format!("data key {data_key_id} is not retiring"),
            );
        }
        if let Err(response) = Self::propose_property(
            ctx.router.clone(),
            shard.id,
            shard.ver,
            request.expected_region_version,
            request.expected_region_conf_ver,
            RETIRING_DATA_KEY_ID,
            encode_retiring_data_key_ids(&[data_key_id]),
        )
        .await
        {
            return response;
        }
        let usage = match ctx
            .kvengine
            .inspect_data_key_usage(shard.id, data_key_id)
            .await
        {
            Ok(usage) => usage,
            Err(err) => return make_response(StatusCode::CONFLICT, err.to_string()),
        };
        if usage.current_data_key_id == Some(data_key_id) || !usage.is_complete() {
            let mut response =
                Self::usage_response(shard.id, data_key_id, Some(&request.request_id), usage);
            *response.status_mut() = StatusCode::PRECONDITION_FAILED;
            return response;
        }

        let meta = match Self::parse_shard_encryption_meta(&shard) {
            Ok(meta) => meta,
            Err(response) => return response,
        };
        if meta.get_current().get_data_key_id() == data_key_id {
            return make_response(
                StatusCode::PRECONDITION_FAILED,
                format!("data key {data_key_id} is still current in encryption metadata"),
            );
        }
        if meta.get_data_keys().contains_key(&data_key_id) {
            return make_response(
                StatusCode::PRECONDITION_FAILED,
                format!(
                    "data key {data_key_id} is still present in region metadata; install the globally authorized final metadata before finalizing the regional retirement"
                ),
            );
        }
        info!(
            "finalized region data-key retirement";
            "region_id" => shard.id,
            "keyspace_id" => request.keyspace_id,
            "data_key_id" => data_key_id,
            "request_id" => &request.request_id,
        );
        match ctx
            .kvengine
            .inspect_data_key_usage(shard.id, data_key_id)
            .await
        {
            Ok(usage) => {
                Self::usage_response(shard.id, data_key_id, Some(&request.request_id), usage)
            }
            Err(err) => make_response(StatusCode::CONFLICT, err.to_string()),
        }
    }

    fn parse_shard_encryption_meta(
        shard: &kvengine::Shard,
    ) -> Result<kvenginepb::EncryptionMeta, Response<Body>> {
        let Some(bytes) = shard.get_property(ENCRYPTION_META_KEY) else {
            return Err(make_response(
                StatusCode::PRECONDITION_FAILED,
                "region does not use CMEK encryption metadata",
            ));
        };
        let mut meta = kvenginepb::EncryptionMeta::default();
        if let Err(err) = meta.merge_from_bytes(&bytes) {
            return Err(make_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("failed to parse encryption metadata: {err}"),
            ));
        }
        Ok(meta)
    }

    async fn propose_property(
        router: RaftRouter,
        region_id: u64,
        region_ver: u64,
        expected_region_version: u64,
        expected_region_conf_ver: u64,
        key: &str,
        value: Vec<u8>,
    ) -> Result<(), Response<Body>> {
        let mut cs = kvengine::new_change_set(region_id, region_ver);
        cs.set_property_key(key.to_string());
        cs.set_property_value(value);
        let (callback, future) = paired_future_callback();
        router.send_store_msg(StoreMsg::ProposeEngineChangeSet {
            region_id,
            cs,
            expected_region_epoch: Some({
                let mut epoch = metapb::RegionEpoch::default();
                epoch.set_version(expected_region_version);
                epoch.set_conf_ver(expected_region_conf_ver);
                epoch
            }),
            callback: Callback::write(Box::new(move |response| callback(response))),
        });
        let response = future.await.map_err(|err| {
            make_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("raft propose channel error: {err:?}"),
            )
        })?;
        if response.response.get_header().has_error() {
            let error = response.response.get_header().get_error();
            let status = if error.has_not_leader() || error.has_epoch_not_match() {
                StatusCode::CONFLICT
            } else if error.has_region_not_found() {
                StatusCode::NOT_FOUND
            } else {
                StatusCode::INTERNAL_SERVER_ERROR
            };
            return Err(make_response(
                status,
                format!("raft propose error: {}", error.get_message()),
            ));
        }
        Ok(())
    }

    fn usage_response(
        region_id: u64,
        data_key_id: u32,
        request_id: Option<&str>,
        usage: DataKeyUsage,
    ) -> Response<Body> {
        let state = if !usage.retirement_property_valid || usage.uninspected_files > 0 {
            "failed"
        } else if !usage.retiring {
            if usage.referenced_file_count() == 0 {
                "complete"
            } else {
                "pending"
            }
        } else if usage.current_data_key_id == Some(data_key_id) {
            "failed"
        } else if usage.is_complete() {
            "complete"
        } else {
            "draining"
        };
        let body = json!({
            "region_id": region_id,
            "data_key_id": data_key_id,
            "request_id": request_id,
            "current_data_key_id": usage.current_data_key_id,
            "retiring": usage.retiring,
            "retirement_property_valid": usage.retirement_property_valid,
            "state": state,
            "referenced_files": usage.referenced_file_count(),
            "referenced_bytes": usage.referenced_bytes(),
            "files_by_type": {
                "sst": usage.sst.file_count,
                "blob": usage.blob.file_count,
                "columnar": usage.columnar.file_count,
                "txn_chunk": usage.txn_chunk.file_count,
            },
            "uninspected_files": usage.uninspected_files,
            "inspection_errors": usage.inspection_errors.iter().map(|error| json!({
                "file_id": error.file_id,
                "file_type": error.file_type.to_string(),
                "message": error.message,
            })).collect::<Vec<_>>(),
        });
        Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body.to_string()))
            .unwrap()
    }
}
