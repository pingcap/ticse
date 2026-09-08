// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{collections::HashMap, str::FromStr};

use hyper::{Body, Method, Request, Response, StatusCode, header};
use kvengine::{
    DataKeyUsage, ENCRYPTION_META_KEY, MANUAL_MAJOR_COMPACTION, MANUAL_MAJOR_COMPACTION_ENABLE,
    MANUAL_MAJOR_COMPACTION_ENABLE_COLUMNAR, Shard,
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

use super::{ShardLeaderCheck, StatusContext, StatusServer, make_response};

#[derive(Deserialize)]
struct DataKeyRewriteRequest {
    keyspace_id: u32,
    region_id: u64,
    data_key_id: u32,
    expected_region_version: u64,
    expected_region_conf_ver: u64,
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
        let request: DataKeyRewriteRequest = match serde_json::from_slice(&body) {
            Ok(request) => request,
            Err(err) => {
                return Ok(make_response(
                    StatusCode::BAD_REQUEST,
                    format!("invalid request body: {err}"),
                ));
            }
        };
        Ok(Self::advance_data_key_rewrite(ctx, request).await)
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
        if let Err(response) =
            Self::require_data_key_rewrite_leader(ctx.clone(), shard.id, shard.ver).await
        {
            return response;
        }
        let shard = match ctx.kvengine.get_shard_with_ver(region_id, shard.ver) {
            Ok(shard) => shard,
            Err(_) => {
                return make_response(
                    StatusCode::CONFLICT,
                    "region changed while checking leadership",
                );
            }
        };
        let meta = match Self::parse_data_key_rewrite_meta(&shard) {
            Ok(meta) => meta,
            Err(response) => return response,
        };
        let usage = shard.inspect_data_key_usage(data_key_id);
        Self::data_key_usage_response(
            StatusCode::OK,
            &shard,
            data_key_id,
            meta.get_data_keys().contains_key(&data_key_id),
            usage,
        )
    }

    async fn advance_data_key_rewrite(
        ctx: StatusContext,
        request: DataKeyRewriteRequest,
    ) -> Response<Body> {
        let Some(shard) = ctx.kvengine.get_shard(request.region_id) else {
            return make_response(
                StatusCode::NOT_FOUND,
                format!("region {} not found", request.region_id),
            );
        };
        if shard.range.keyspace_id != request.keyspace_id {
            return make_response(
                StatusCode::BAD_REQUEST,
                format!(
                    "region {} belongs to keyspace {}, not keyspace {}",
                    request.region_id, shard.range.keyspace_id, request.keyspace_id
                ),
            );
        }
        if shard.ver != request.expected_region_version {
            return make_response(
                StatusCode::CONFLICT,
                format!(
                    "region version changed: expected {}, current {}",
                    request.expected_region_version, shard.ver
                ),
            );
        }
        if let Err(response) =
            Self::require_data_key_rewrite_leader(ctx.clone(), shard.id, shard.ver).await
        {
            return response;
        }
        let shard = match ctx
            .kvengine
            .get_shard_with_ver(request.region_id, shard.ver)
        {
            Ok(shard) => shard,
            Err(_) => {
                return make_response(
                    StatusCode::CONFLICT,
                    "region changed while checking leadership",
                );
            }
        };

        let meta = match Self::parse_data_key_rewrite_meta(&shard) {
            Ok(meta) => meta,
            Err(response) => return response,
        };
        let data_key_id = request.data_key_id;
        let usage = shard.inspect_data_key_usage(data_key_id);
        let data_key_present = meta.get_data_keys().contains_key(&data_key_id);
        if usage.current_data_key_id == Some(data_key_id) {
            return Self::data_key_usage_response(
                StatusCode::PRECONDITION_FAILED,
                &shard,
                data_key_id,
                data_key_present,
                usage,
            );
        }
        if usage.uninspected_files > 0 {
            return Self::data_key_usage_response(
                StatusCode::CONFLICT,
                &shard,
                data_key_id,
                data_key_present,
                usage,
            );
        }
        if shard.is_compacting() || shard.has_pending_manual_major_compaction() {
            return Self::data_key_usage_response(
                StatusCode::ACCEPTED,
                &shard,
                data_key_id,
                data_key_present,
                usage,
            );
        }
        if usage.is_complete() {
            return Self::data_key_usage_response(
                StatusCode::OK,
                &shard,
                data_key_id,
                data_key_present,
                usage,
            );
        }
        if !data_key_present {
            return Self::data_key_usage_response(
                StatusCode::PRECONDITION_FAILED,
                &shard,
                data_key_id,
                false,
                usage,
            );
        }

        let current_key = match shard.try_get_encryption_key() {
            Ok(Some(key)) => key,
            Ok(None) => {
                return make_response(
                    StatusCode::PRECONDITION_FAILED,
                    "region encryption is disabled",
                );
            }
            Err(err) => {
                return make_response(
                    StatusCode::SERVICE_UNAVAILABLE,
                    format!("current data key is unavailable: {err}"),
                );
            }
        };
        let historical_header =
            match cloud_encryption::encryption_header_from_data_key_id(data_key_id) {
                Ok(header) => header,
                Err(err) => return make_response(StatusCode::BAD_REQUEST, err.to_string()),
            };
        if let Err(err) = current_key.switch_if_header_mismatch(historical_header) {
            return make_response(
                StatusCode::SERVICE_UNAVAILABLE,
                format!("data key {data_key_id} is unavailable: {err}"),
            );
        }

        let major_compaction = if usage.sst.file_count > 0 || usage.blob.file_count > 0 {
            MANUAL_MAJOR_COMPACTION_ENABLE
        } else if usage.columnar.file_count > 0 {
            MANUAL_MAJOR_COMPACTION_ENABLE_COLUMNAR
        } else {
            return Self::data_key_usage_response(
                StatusCode::CONFLICT,
                &shard,
                data_key_id,
                true,
                usage,
            );
        };

        info!(
            "advance region data-key rewrite";
            "region_id" => shard.id,
            "keyspace_id" => request.keyspace_id,
            "data_key_id" => data_key_id,
            "columnar" => major_compaction == MANUAL_MAJOR_COMPACTION_ENABLE_COLUMNAR,
        );
        if let Err(response) = Self::propose_data_key_rewrite_property(
            ctx.router,
            shard.id,
            shard.ver,
            request.expected_region_version,
            request.expected_region_conf_ver,
            major_compaction,
        )
        .await
        {
            return response;
        }

        let usage = shard.inspect_data_key_usage(data_key_id);
        Self::data_key_usage_response(StatusCode::ACCEPTED, &shard, data_key_id, true, usage)
    }

    async fn require_data_key_rewrite_leader(
        ctx: StatusContext,
        region_id: u64,
        region_ver: u64,
    ) -> Result<(), Response<Body>> {
        match Self::check_kvengine_shard_leader(ctx, region_id, region_ver).await {
            Ok(ShardLeaderCheck::Leader) => Ok(()),
            Ok(ShardLeaderCheck::RegionError(_)) => Err(make_response(
                StatusCode::CONFLICT,
                "region is not led by this store or its epoch changed",
            )),
            Err(err) => Err(make_response(StatusCode::INTERNAL_SERVER_ERROR, err)),
        }
    }

    fn parse_data_key_rewrite_meta(
        shard: &Shard,
    ) -> Result<kvenginepb::EncryptionMeta, Response<Body>> {
        let Some(bytes) = shard.get_property(ENCRYPTION_META_KEY) else {
            return Err(make_response(
                StatusCode::PRECONDITION_FAILED,
                "region does not use CMEK encryption metadata",
            ));
        };
        let mut meta = kvenginepb::EncryptionMeta::default();
        meta.merge_from_bytes(&bytes).map_err(|err| {
            make_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("failed to parse encryption metadata: {err}"),
            )
        })?;
        Ok(meta)
    }

    async fn propose_data_key_rewrite_property(
        router: RaftRouter,
        region_id: u64,
        region_ver: u64,
        expected_region_version: u64,
        expected_region_conf_ver: u64,
        value: &[u8],
    ) -> Result<(), Response<Body>> {
        let mut change_set = kvengine::new_change_set(region_id, region_ver);
        change_set.set_property_key(MANUAL_MAJOR_COMPACTION.to_string());
        change_set.set_property_value(value.to_vec());
        let (callback, future) = paired_future_callback();
        router.send_store_msg(StoreMsg::ProposeEngineChangeSet {
            region_id,
            cs: change_set,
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

    fn data_key_usage_response(
        status: StatusCode,
        shard: &Shard,
        data_key_id: u32,
        data_key_present: bool,
        usage: DataKeyUsage,
    ) -> Response<Body> {
        let background_output_pending =
            shard.is_compacting() || shard.has_pending_manual_major_compaction();
        let (state, next_action) = data_key_rewrite_state(
            data_key_id,
            data_key_present,
            background_output_pending,
            &usage,
        );
        let body = json!({
            "region_id": shard.id,
            "region_version": shard.ver,
            "data_key_id": data_key_id,
            "data_key_present": data_key_present,
            "current_data_key_id": usage.current_data_key_id,
            "state": state,
            "next_action": next_action,
            "referenced_files": usage.referenced_file_count(),
            "referenced_bytes": usage.referenced_bytes(),
            "files_by_type": {
                "sst": usage.sst.file_count,
                "blob": usage.blob.file_count,
                "columnar": usage.columnar.file_count,
                "txn_chunk": usage.txn_chunk.file_count,
            },
            "uninspected_files": usage.uninspected_files,
            "compacting": shard.is_compacting(),
            "major_compaction_pending": shard.has_pending_manual_major_compaction(),
        });
        Response::builder()
            .status(status)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body.to_string()))
            .unwrap()
    }
}

fn data_key_rewrite_state(
    data_key_id: u32,
    data_key_present: bool,
    background_output_pending: bool,
    usage: &DataKeyUsage,
) -> (&'static str, &'static str) {
    if usage.current_data_key_id == Some(data_key_id) {
        return ("blocked", "rotate_current_data_key");
    }
    if usage.uninspected_files > 0 {
        return ("blocked", "wait_for_file_preparation");
    }
    if background_output_pending {
        return ("draining", "wait_for_background_output");
    }
    if usage.is_complete() {
        return ("complete", "none");
    }
    if !data_key_present {
        return ("blocked", "restore_data_key_metadata");
    }
    if usage.sst.file_count > 0 || usage.blob.file_count > 0 {
        return ("draining", "row_major_compaction");
    }
    if usage.columnar.file_count > 0 {
        return ("draining", "columnar_major_compaction");
    }
    ("blocked", "wait_for_transactions")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_data_key_rewrite_state_comes_from_usage() {
        let mut usage = DataKeyUsage {
            current_data_key_id: Some(9),
            ..Default::default()
        };
        assert_eq!(
            data_key_rewrite_state(7, true, false, &usage),
            ("complete", "none")
        );

        usage.sst.file_count = 1;
        assert_eq!(
            data_key_rewrite_state(7, true, false, &usage),
            ("draining", "row_major_compaction")
        );

        usage.sst.file_count = 0;
        usage.txn_chunk.file_count = 1;
        assert_eq!(
            data_key_rewrite_state(7, true, false, &usage),
            ("blocked", "wait_for_transactions")
        );

        usage.txn_chunk.file_count = 0;
        assert_eq!(
            data_key_rewrite_state(7, true, true, &usage),
            ("draining", "wait_for_background_output")
        );
    }
}
