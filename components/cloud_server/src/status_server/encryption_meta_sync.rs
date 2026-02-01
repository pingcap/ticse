// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;

use hyper::{self, header, Body, Request, Response, StatusCode};
use kvengine::{dfs, Shard, ENCRYPTION_META_KEY};
use protobuf::Message;
use rfstore::{
    store::{Callback, StoreMsg},
    RaftRouter, RaftStoreRouter,
};
use tikv_util::future::paired_future_callback;

use super::{
    make_response, EncryptionMetaSyncLatestRequest, EncryptionMetaSyncLatestResponse, StatusServer,
};

type SyncLatestError = super::encryption_meta::DeriveError;

enum SyncLatestExistingMetaFileIdCheck {
    AlreadySynced { file_id: u64, data_key_id: u32 },
    ReadyToSync,
}

#[derive(Debug)]
struct DataKeysValidationError {
    missing: Vec<u32>,
    ciphertext_mismatch: Vec<u32>,
}

impl DataKeysValidationError {
    fn is_empty(&self) -> bool {
        self.missing.is_empty() && self.ciphertext_mismatch.is_empty()
    }
}

/// Validates that all data keys from `old_meta` exist in `new_meta`, and their
/// ciphertext matches.
fn validate_data_keys_subset(
    old_meta: &kvenginepb::EncryptionMeta,
    new_meta: &kvenginepb::EncryptionMeta,
) -> Result<(), DataKeysValidationError> {
    let mut err = DataKeysValidationError {
        missing: Vec::new(),
        ciphertext_mismatch: Vec::new(),
    };

    for (&key_id, old_key) in old_meta.get_data_keys().iter() {
        match new_meta.get_data_keys().get(&key_id) {
            None => err.missing.push(key_id),
            Some(new_key) => {
                if old_key.get_ciphertext() != new_key.get_ciphertext() {
                    err.ciphertext_mismatch.push(key_id);
                }
            }
        }
    }

    if err.is_empty() {
        Ok(())
    } else {
        err.missing.sort_unstable();
        err.ciphertext_mismatch.sort_unstable();
        Err(err)
    }
}

impl StatusServer {
    pub(super) async fn sync_latest_encryption_meta(
        req: Request<Body>,
        engine: kvengine::Engine,
        router: RaftRouter,
    ) -> hyper::Result<Response<Body>> {
        let body = hyper::body::to_bytes(req.into_body()).await?;

        let request: EncryptionMetaSyncLatestRequest = match serde_json::from_slice(&body) {
            Ok(r) => r,
            Err(e) => {
                return Ok(make_response(
                    StatusCode::BAD_REQUEST,
                    format!("invalid request body: {}", e),
                ));
            }
        };

        let (shard, existing_meta) = match Self::get_shard_and_encryption_meta(&engine, &request) {
            Ok(res) => res,
            Err(e) => return Ok(make_response(e.status_code(), e.to_string())),
        };

        match Self::validate_request(&request, &shard, &existing_meta) {
            Ok(SyncLatestExistingMetaFileIdCheck::AlreadySynced {
                file_id,
                data_key_id,
            }) => {
                let response = EncryptionMetaSyncLatestResponse {
                    file_id,
                    data_key_id,
                    synced: false,
                };
                return Ok(Response::builder()
                    .status(StatusCode::OK)
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(serde_json::to_string(&response).unwrap()))
                    .unwrap());
            }
            Ok(SyncLatestExistingMetaFileIdCheck::ReadyToSync) => {}
            Err(e) => return Ok(make_response(e.status_code(), e.to_string())),
        };

        let (new_meta_bytes, new_meta) = match Self::get_new_meta(&engine, &request).await {
            Ok(res) => res,
            Err(e) => return Ok(make_response(e.status_code(), e.to_string())),
        };

        let new_current_data_key_id =
            match Self::validate_new_meta(&request, &existing_meta, &new_meta) {
                Ok(id) => id,
                Err(e) => return Ok(make_response(e.status_code(), e.to_string())),
            };

        let mut cs = kvengine::new_change_set(shard.id, shard.ver);
        cs.set_property_key(ENCRYPTION_META_KEY.to_string());
        cs.set_property_value(new_meta_bytes.to_vec());

        // Send ChangeSet through raftstore to fill request header correctly.
        let (cb, fut) = paired_future_callback();
        let callback = Callback::write(Box::new(move |res| {
            cb(res);
        }));
        router.send_store_msg(StoreMsg::ProposeEngineChangeSet {
            region_id: request.region_id,
            cs,
            callback,
        });

        // Wait for apply to complete
        let res = match fut.await {
            Ok(res) => res,
            Err(e) => {
                return Ok(make_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("raft propose channel error: {:?}", e),
                ));
            }
        };

        if res.response.get_header().has_error() {
            let err = res.response.get_header().get_error();
            if err.has_not_leader() || err.has_epoch_not_match() {
                return Ok(make_response(
                    StatusCode::CONFLICT,
                    format!("raft propose error: {}", err.get_message()),
                ));
            }
            return Ok(make_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("raft propose error: {}", err.get_message()),
            ));
        }

        let response = EncryptionMetaSyncLatestResponse {
            file_id: request.next_file_id,
            data_key_id: new_current_data_key_id,
            synced: true,
        };
        Ok(Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(serde_json::to_string(&response).unwrap()))
            .unwrap())
    }

    fn get_shard_and_encryption_meta(
        engine: &kvengine::Engine,
        request: &EncryptionMetaSyncLatestRequest,
    ) -> Result<(Arc<Shard>, kvenginepb::EncryptionMeta), SyncLatestError> {
        let shard = engine.get_shard(request.region_id).ok_or_else(|| {
            SyncLatestError::NotFound(format!("shard {} not found", request.region_id))
        })?;

        // Get existing encryption meta from shard
        let existing_meta_bytes = shard.get_property(ENCRYPTION_META_KEY).ok_or_else(|| {
            SyncLatestError::NotFound("encryption meta not found in shard".to_string())
        })?;

        let mut existing_meta = kvenginepb::EncryptionMeta::default();
        existing_meta
            .merge_from_bytes(&existing_meta_bytes)
            .map_err(|e| {
                SyncLatestError::Internal(format!("failed to parse encryption meta: {}", e))
            })?;

        Ok((shard, existing_meta))
    }

    fn validate_request(
        request: &EncryptionMetaSyncLatestRequest,
        shard: &Shard,
        existing_meta: &kvenginepb::EncryptionMeta,
    ) -> Result<SyncLatestExistingMetaFileIdCheck, SyncLatestError> {
        if request.next_file_id <= request.current_file_id {
            return Err(SyncLatestError::BadRequest(format!(
                "next_file_id {} must be greater than current_file_id {}",
                request.next_file_id, request.current_file_id
            )));
        }

        // Validate that region_id belongs to the specified keyspace_id
        if shard.range.keyspace_id != request.keyspace_id {
            return Err(SyncLatestError::BadRequest(format!(
                "region {} belongs to keyspace {}, not keyspace {}",
                request.region_id, shard.range.keyspace_id, request.keyspace_id
            )));
        }

        if existing_meta.get_keyspace_id() != request.keyspace_id {
            return Err(SyncLatestError::BadRequest(format!(
                "existing encryption meta keyspace_id {} does not match request keyspace_id {}",
                existing_meta.get_keyspace_id(),
                request.keyspace_id
            )));
        }

        let current_file_id = existing_meta.get_current().get_file_id();

        if current_file_id == request.next_file_id {
            return Ok(SyncLatestExistingMetaFileIdCheck::AlreadySynced {
                file_id: current_file_id,
                data_key_id: existing_meta.get_current().get_data_key_id(),
            });
        }

        if current_file_id != request.current_file_id {
            return Err(SyncLatestError::Conflict(format!(
                "file_id mismatch: expected {}, got {}",
                request.current_file_id, current_file_id
            )));
        }

        Ok(SyncLatestExistingMetaFileIdCheck::ReadyToSync)
    }

    async fn get_new_meta(
        engine: &kvengine::Engine,
        request: &EncryptionMetaSyncLatestRequest,
    ) -> Result<(bytes::Bytes, kvenginepb::EncryptionMeta), SyncLatestError> {
        // Read new encryption meta from S3
        let mut opts = dfs::Options::default();
        opts.file_type = dfs::FileType::EncryptionDict;
        let new_meta_bytes = engine
            .core
            .fs
            .read_file(request.next_file_id, opts)
            .await
            .map_err(|e| {
                SyncLatestError::Internal(format!("failed to read encryption meta from S3: {}", e))
            })?;

        let mut new_meta = kvenginepb::EncryptionMeta::default();
        new_meta.merge_from_bytes(&new_meta_bytes).map_err(|e| {
            SyncLatestError::Internal(format!("failed to parse new encryption meta: {}", e))
        })?;

        Ok((new_meta_bytes, new_meta))
    }

    fn validate_new_meta(
        request: &EncryptionMetaSyncLatestRequest,
        existing_meta: &kvenginepb::EncryptionMeta,
        new_meta: &kvenginepb::EncryptionMeta,
    ) -> Result<u32, SyncLatestError> {
        if new_meta.get_keyspace_id() != request.keyspace_id {
            return Err(SyncLatestError::BadRequest(format!(
                "new encryption meta keyspace_id {} does not match request keyspace_id {}",
                new_meta.get_keyspace_id(),
                request.keyspace_id
            )));
        }

        if new_meta.get_current().get_file_id() != request.next_file_id {
            return Err(SyncLatestError::BadRequest(format!(
                "new encryption meta current.file_id {} does not match next_file_id {}",
                new_meta.get_current().get_file_id(),
                request.next_file_id
            )));
        }

        if new_meta.get_current().get_file_id() <= existing_meta.get_current().get_file_id() {
            return Err(SyncLatestError::BadRequest(format!(
                "new encryption meta current.file_id {} is not newer than current.file_id {}",
                new_meta.get_current().get_file_id(),
                existing_meta.get_current().get_file_id(),
            )));
        }

        let new_current_data_key_id = new_meta.get_current().get_data_key_id();
        if !new_meta
            .get_data_keys()
            .contains_key(&new_current_data_key_id)
        {
            return Err(SyncLatestError::BadRequest(format!(
                "new encryption meta missing current data_key_id {}",
                new_current_data_key_id
            )));
        }

        // Validate that all existing data keys exist in new meta, and their ciphertext
        // matches.
        if let Err(err) = validate_data_keys_subset(existing_meta, new_meta) {
            return Err(SyncLatestError::BadRequest(format!(
                "new encryption meta has incompatible data keys: missing={:?}, ciphertext_mismatch={:?}",
                err.missing, err.ciphertext_mismatch
            )));
        }

        Ok(new_current_data_key_id)
    }
}
