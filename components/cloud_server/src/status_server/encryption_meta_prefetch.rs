// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use encryption_conf_change::{EncryptionMetaPrefetchRequest, EncryptionMetaPrefetchResponse};
use hyper::{header, Body, Request, Response, StatusCode};
use kvengine::dfs;
use protobuf::Message;
use tikv_util::stream::RetryError;

use super::{make_response, StatusServer};

impl StatusServer {
    pub(super) async fn prefetch_encryption_meta(
        req: Request<Body>,
        engine: kvengine::Engine,
    ) -> hyper::Result<Response<Body>> {
        let body = hyper::body::to_bytes(req.into_body()).await?;

        let request: EncryptionMetaPrefetchRequest = match serde_json::from_slice(&body) {
            Ok(r) => r,
            Err(e) => {
                return Ok(make_response(
                    StatusCode::BAD_REQUEST,
                    format!("invalid request body: {}", e),
                ));
            }
        };

        if request.keyspace_id == 0 {
            return Ok(make_response(
                StatusCode::BAD_REQUEST,
                "SYSTEM keyspace (keyspace_id=0) does not support encryption.",
            ));
        }
        if request.file_id == 0 {
            return Ok(make_response(StatusCode::BAD_REQUEST, "invalid file_id=0"));
        }

        // Read encryption meta from S3.
        let mut opts = dfs::Options::default();
        opts.file_type = dfs::FileType::EncryptionDict;
        let meta_bytes = match engine.core.fs.read_file(request.file_id, opts).await {
            Ok(b) => b,
            Err(e) => {
                return Ok(make_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("failed to read encryption meta from S3: {}", e),
                ));
            }
        };

        let mut meta = kvenginepb::EncryptionMeta::default();
        if let Err(e) = meta.merge_from_bytes(&meta_bytes) {
            return Ok(make_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("failed to parse encryption meta: {}", e),
            ));
        }
        if meta.get_keyspace_id() != request.keyspace_id {
            return Ok(make_response(
                StatusCode::BAD_REQUEST,
                format!(
                    "encryption meta keyspace_id {} does not match request keyspace_id {}",
                    meta.get_keyspace_id(),
                    request.keyspace_id
                ),
            ));
        }
        if meta.get_current().get_file_id() != request.file_id {
            return Ok(make_response(
                StatusCode::BAD_REQUEST,
                format!(
                    "encryption meta current.file_id {} does not match request file_id {}",
                    meta.get_current().get_file_id(),
                    request.file_id
                ),
            ));
        }

        if !meta.has_master_key() || meta.get_master_key().get_ciphertext().is_empty() {
            return Ok(make_response(
                StatusCode::BAD_REQUEST,
                "encryption meta missing master key ciphertext",
            ));
        }

        let data_key_id = meta.get_current().get_data_key_id();
        let master_key = meta.get_master_key().clone();

        let encryption_key_manager = engine.get_encryption_key_manager();
        let keyspace_id = request.keyspace_id;
        let res = match tokio::task::spawn_blocking(move || {
            encryption_key_manager.decrypt_master_key_only(keyspace_id, &master_key)
        })
        .await
        {
            Ok(r) => r,
            Err(e) => {
                return Ok(make_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("prefetch task join error: {}", e),
                ));
            }
        };

        match res {
            Ok(_) => {
                let response = EncryptionMetaPrefetchResponse {
                    file_id: request.file_id,
                    data_key_id,
                    ready: true,
                };
                Ok(Response::builder()
                    .status(StatusCode::OK)
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(serde_json::to_string(&response).unwrap()))
                    .unwrap())
            }
            Err(cloud_encryption::EncryptionKeyError::Cloud(e)) if e.is_retryable() => {
                Ok(make_response(
                    StatusCode::SERVICE_UNAVAILABLE,
                    format!("master key temporarily unavailable: {}", e),
                ))
            }
            Err(err) => Ok(make_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("failed to prefetch master key: {}", err),
            )),
        }
    }
}
