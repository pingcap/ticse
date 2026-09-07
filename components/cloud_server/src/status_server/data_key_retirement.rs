// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{collections::HashMap, str::FromStr, sync::Arc};

use hyper::{Body, Method, Request, Response, StatusCode, header};
use kvengine::{
    DataKeyUsage, ENCRYPTION_META_KEY, RETIRING_DATA_KEY_ID, encode_retiring_data_key_id,
};
use protobuf::Message;
use rfstore::{
    RaftRouter, RaftStoreRouter,
    store::{Callback, StoreMsg},
};
use serde_json::json;
use tikv_util::future::paired_future_callback;

use super::{StatusContext, StatusServer, make_response};

#[derive(Deserialize)]
struct DataKeyRetirementRequest {
    keyspace_id: u32,
    region_id: u64,
    data_key_id: u32,
    action: DataKeyRetirementAction,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum DataKeyRetirementAction {
    Start,
    Finalize,
}

impl StatusServer {
    pub(super) async fn handle_data_key_retirement(
        req: Request<Body>,
        ctx: StatusContext,
    ) -> hyper::Result<Response<Body>> {
        if req.method() == Method::GET {
            return Ok(Self::data_key_retirement_status(&req, &ctx));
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
                Self::start_data_key_retirement(ctx, shard, request.data_key_id).await
            }
            DataKeyRetirementAction::Finalize => {
                Self::finalize_data_key_retirement(ctx, shard, request.data_key_id).await
            }
        };
        Ok(response)
    }

    fn data_key_retirement_status(req: &Request<Body>, ctx: &StatusContext) -> Response<Body> {
        let query = req.uri().query().unwrap_or("");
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
        let Some(shard) = ctx.kvengine.get_shard(region_id) else {
            return make_response(
                StatusCode::NOT_FOUND,
                format!("region {region_id} not found"),
            );
        };
        Self::usage_response(
            region_id,
            data_key_id,
            shard.inspect_data_key_usage(data_key_id),
        )
    }

    async fn start_data_key_retirement(
        ctx: StatusContext,
        shard: Arc<kvengine::Shard>,
        data_key_id: u32,
    ) -> Response<Body> {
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
        if !meta.get_data_keys().contains_key(&data_key_id) {
            return make_response(
                StatusCode::BAD_REQUEST,
                format!("data key {data_key_id} is absent from region metadata"),
            );
        }
        if shard.get_property(RETIRING_DATA_KEY_ID).is_some()
            && shard.retiring_data_key_id().is_none()
        {
            return make_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "region has an invalid data-key retirement property",
            );
        }
        if let Some(existing) = shard.retiring_data_key_id() {
            if existing != data_key_id {
                return make_response(
                    StatusCode::CONFLICT,
                    format!("region is already retiring data key {existing}"),
                );
            }
        } else if let Err(response) = Self::propose_property(
            ctx.router.clone(),
            shard.id,
            shard.ver,
            RETIRING_DATA_KEY_ID,
            encode_retiring_data_key_id(data_key_id).to_vec(),
        )
        .await
        {
            return response;
        }

        Self::usage_response(
            shard.id,
            data_key_id,
            shard.inspect_data_key_usage(data_key_id),
        )
    }

    async fn finalize_data_key_retirement(
        ctx: StatusContext,
        shard: Arc<kvengine::Shard>,
        data_key_id: u32,
    ) -> Response<Body> {
        if shard.get_property(RETIRING_DATA_KEY_ID).is_some()
            && shard.retiring_data_key_id().is_none()
        {
            return make_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "region has an invalid data-key retirement property",
            );
        }
        if shard.retiring_data_key_id() != Some(data_key_id) {
            return make_response(
                StatusCode::PRECONDITION_FAILED,
                format!("data key {data_key_id} is not retiring"),
            );
        }
        let usage = shard.inspect_data_key_usage(data_key_id);
        if usage.current_data_key_id == Some(data_key_id) || !usage.is_complete() {
            let mut response = Self::usage_response(shard.id, data_key_id, usage);
            *response.status_mut() = StatusCode::PRECONDITION_FAILED;
            return response;
        }

        let mut meta = match Self::parse_shard_encryption_meta(&shard) {
            Ok(meta) => meta,
            Err(response) => return response,
        };
        if meta.get_current().get_data_key_id() == data_key_id {
            return make_response(
                StatusCode::PRECONDITION_FAILED,
                format!("data key {data_key_id} is still current in encryption metadata"),
            );
        }
        if meta.mut_data_keys().remove(&data_key_id).is_some() {
            let bytes = match meta.write_to_bytes() {
                Ok(bytes) => bytes,
                Err(err) => {
                    return make_response(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        format!("failed to serialize encryption metadata: {err}"),
                    );
                }
            };
            if let Err(response) = Self::propose_property(
                ctx.router.clone(),
                shard.id,
                shard.ver,
                ENCRYPTION_META_KEY,
                bytes,
            )
            .await
            {
                return response;
            }
        }
        if let Err(response) = Self::propose_property(
            ctx.router.clone(),
            shard.id,
            shard.ver,
            RETIRING_DATA_KEY_ID,
            Vec::new(),
        )
        .await
        {
            return response;
        }

        Self::usage_response(
            shard.id,
            data_key_id,
            shard.inspect_data_key_usage(data_key_id),
        )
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
            expected_region_epoch: None,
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

    fn usage_response(region_id: u64, data_key_id: u32, usage: DataKeyUsage) -> Response<Body> {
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
        });
        Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body.to_string()))
            .unwrap()
    }
}
