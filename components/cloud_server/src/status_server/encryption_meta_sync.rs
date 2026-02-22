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

enum SyncCheck {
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

fn validate_master_key_match(
    existing_meta: &kvenginepb::EncryptionMeta,
    new_meta: &kvenginepb::EncryptionMeta,
) -> Result<(), SyncLatestError> {
    if !existing_meta.has_master_key() {
        return Err(SyncLatestError::Internal(
            "existing encryption meta missing master_key".to_string(),
        ));
    }
    if !new_meta.has_master_key() {
        return Err(SyncLatestError::BadRequest(
            "new encryption meta missing master_key".to_string(),
        ));
    }

    let old = existing_meta.get_master_key();
    let new = new_meta.get_master_key();
    // These fields define how we locate the KMS and must not change during
    // sync-latest.
    let mut mismatch = Vec::new();
    if old.get_vendor() != new.get_vendor() {
        mismatch.push("vendor");
    }
    if old.get_region() != new.get_region() {
        mismatch.push("region");
    }
    if old.get_endpoint() != new.get_endpoint() {
        mismatch.push("endpoint");
    }

    if !mismatch.is_empty() {
        Err(SyncLatestError::BadRequest(format!(
            "new encryption meta has incompatible master key: mismatch={:?}",
            mismatch
        )))
    } else if old.get_cmek_id() == new.get_cmek_id() && old.get_ciphertext() == new.get_ciphertext()
    {
        Ok(())
    } else {
        // "change-cmek" rewraps the same master key plaintext to a new cmek_id,
        // which changes cmek_id and ciphertext while keeping data keys intact.
        // We can't decrypt/compare plaintext here, so enforce that the current
        // data key remains unchanged; the caller already validated that all
        // existing data keys have identical ciphertext.
        if existing_meta.get_current().get_data_key_id() != new_meta.get_current().get_data_key_id()
        {
            return Err(SyncLatestError::BadRequest(format!(
                "new encryption meta changes master key but also changes current data key (old_data_key_id={}, new_data_key_id={})",
                existing_meta.get_current().get_data_key_id(),
                new_meta.get_current().get_data_key_id(),
            )));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_meta(
        keyspace_id: u32,
        file_id: u64,
        data_key_id: u32,
        data_key_ciphertext: Vec<u8>,
        vendor: &str,
        cmek_id: &str,
        region: &str,
        endpoint: &str,
        master_key_ciphertext: Vec<u8>,
    ) -> kvenginepb::EncryptionMeta {
        let mut meta = kvenginepb::EncryptionMeta::default();
        meta.set_keyspace_id(keyspace_id);

        let mut epoch = kvenginepb::EncryptionEpoch::default();
        epoch.set_file_id(file_id);
        epoch.set_data_key_id(data_key_id);
        meta.set_current(epoch);

        let mut mk = kvenginepb::MasterKey::default();
        mk.set_vendor(vendor.to_owned());
        mk.set_cmek_id(cmek_id.to_owned());
        mk.set_region(region.to_owned());
        mk.set_endpoint(endpoint.to_owned());
        mk.set_ciphertext(master_key_ciphertext);
        meta.set_master_key(mk);

        let mut dk = kvenginepb::DataKey::default();
        dk.set_ciphertext(data_key_ciphertext);
        meta.mut_data_keys().insert(data_key_id, dk);

        meta
    }

    #[test]
    fn test_sync_latest_allows_change_cmek_master_key_ciphertext_change() {
        let old = make_meta(
            42,
            100,
            7,
            vec![1, 2, 3],
            "aws",
            "old-cmek",
            "us-west-2",
            "kms.amazonaws.com",
            vec![9, 9, 9],
        );
        let new = make_meta(
            42,
            200,
            7,
            vec![1, 2, 3],
            "aws",
            "new-cmek",
            "us-west-2",
            "kms.amazonaws.com",
            vec![8, 8, 8],
        );

        // data keys subset check is done by caller; emulate it here.
        validate_data_keys_subset(&old, &new).unwrap();
        validate_master_key_match(&old, &new).unwrap();
    }

    #[test]
    fn test_sync_latest_rejects_master_key_change_with_data_key_change() {
        let old = make_meta(
            42,
            100,
            7,
            vec![1, 2, 3],
            "aws",
            "old-cmek",
            "us-west-2",
            "kms.amazonaws.com",
            vec![9, 9, 9],
        );
        let new = make_meta(
            42,
            200,
            8,
            vec![1, 2, 3],
            "aws",
            "new-cmek",
            "us-west-2",
            "kms.amazonaws.com",
            vec![8, 8, 8],
        );

        // caller would fail subset check already if old data key is missing;
        // include it so we specifically exercise master-key validation.
        let mut new2 = new;
        let mut old_dk = kvenginepb::DataKey::default();
        old_dk.set_ciphertext(vec![1, 2, 3]);
        new2.mut_data_keys().insert(7, old_dk);

        validate_data_keys_subset(&old, &new2).unwrap();
        let err = validate_master_key_match(&old, &new2).unwrap_err();
        assert_eq!(err.status_code(), StatusCode::BAD_REQUEST);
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

        match Self::validate_request(&request, &shard, existing_meta.as_ref()) {
            Ok(SyncCheck::AlreadySynced {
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
            Ok(SyncCheck::ReadyToSync) => {}
            Err(e) => return Ok(make_response(e.status_code(), e.to_string())),
        };

        let (new_meta_bytes, new_meta) = match Self::get_new_meta(&engine, &request).await {
            Ok(res) => res,
            Err(e) => return Ok(make_response(e.status_code(), e.to_string())),
        };

        let new_current_data_key_id =
            match Self::validate_new_meta(&request, existing_meta.as_ref(), &new_meta) {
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
    ) -> Result<(Arc<Shard>, Option<kvenginepb::EncryptionMeta>), SyncLatestError> {
        let shard = engine.get_shard(request.region_id).ok_or_else(|| {
            SyncLatestError::NotFound(format!("shard {} not found", request.region_id))
        })?;

        // Get existing encryption meta from shard. It may be missing when we
        // enable CMEK for a previously unencrypted keyspace.
        let existing_meta_bytes = match shard.get_property(ENCRYPTION_META_KEY) {
            Some(b) => b,
            None => return Ok((shard, None)),
        };

        if existing_meta_bytes.is_empty() {
            warn!(
                "sync_latest_encryption_meta: shard ENCRYPTION_META_KEY is empty bytes; treating as corruption";
                "region_id" => request.region_id,
                "keyspace_id" => request.keyspace_id,
            );
            return Err(SyncLatestError::Internal(
                "encryption meta property is empty bytes".to_string(),
            ));
        }

        let mut existing_meta = kvenginepb::EncryptionMeta::default();
        existing_meta
            .merge_from_bytes(&existing_meta_bytes)
            .map_err(|e| {
                SyncLatestError::Internal(format!("failed to parse encryption meta: {}", e))
            })?;

        Ok((shard, Some(existing_meta)))
    }

    fn validate_request(
        request: &EncryptionMetaSyncLatestRequest,
        shard: &Shard,
        existing_meta: Option<&kvenginepb::EncryptionMeta>,
    ) -> Result<SyncCheck, SyncLatestError> {
        if request.next_file_id <= request.current_file_id {
            return Err(SyncLatestError::BadRequest(format!(
                "next_file_id {} must be greater than current_file_id {}",
                request.next_file_id, request.current_file_id
            )));
        }

        if request.next_file_id == 0 {
            return Err(SyncLatestError::BadRequest(
                "next_file_id must be non-zero".to_string(),
            ));
        }

        // Validate that region_id belongs to the specified keyspace_id
        if shard.range.keyspace_id != request.keyspace_id {
            return Err(SyncLatestError::BadRequest(format!(
                "region {} belongs to keyspace {}, not keyspace {}",
                request.region_id, shard.range.keyspace_id, request.keyspace_id
            )));
        }

        let Some(existing_meta) = existing_meta else {
            if request.current_file_id != 0 {
                return Err(SyncLatestError::Conflict(format!(
                    "no existing encryption meta in shard, expected current_file_id 0, got {}",
                    request.current_file_id
                )));
            }
            return Ok(SyncCheck::ReadyToSync);
        };

        if existing_meta.get_keyspace_id() != request.keyspace_id {
            return Err(SyncLatestError::BadRequest(format!(
                "existing encryption meta keyspace_id {} does not match request keyspace_id {}",
                existing_meta.get_keyspace_id(),
                request.keyspace_id
            )));
        }

        let current_file_id = existing_meta.get_current().get_file_id();

        if current_file_id == request.next_file_id {
            return Ok(SyncCheck::AlreadySynced {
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

        Ok(SyncCheck::ReadyToSync)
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
        existing_meta: Option<&kvenginepb::EncryptionMeta>,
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

        if !new_meta.has_master_key() || new_meta.get_master_key().get_ciphertext().is_empty() {
            return Err(SyncLatestError::BadRequest(
                "new encryption meta missing master key ciphertext".to_string(),
            ));
        }

        if let Some(existing_meta) = existing_meta {
            if new_meta.get_current().get_file_id() <= existing_meta.get_current().get_file_id() {
                return Err(SyncLatestError::BadRequest(format!(
                    "new encryption meta current.file_id {} is not newer than current.file_id {}",
                    new_meta.get_current().get_file_id(),
                    existing_meta.get_current().get_file_id(),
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

            validate_master_key_match(existing_meta, new_meta)?;
        }

        Ok(new_current_data_key_id)
    }
}
