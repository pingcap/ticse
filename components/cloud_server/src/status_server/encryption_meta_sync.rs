// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;

use cloud_encryption::{
    EncryptionKeyError, master_key_encryption_context, probe_current_data_key_from_encryption_meta,
};
use hyper::{self, Body, Request, Response, StatusCode, header};
use kvengine::{ENCRYPTION_META_KEY, Shard, dfs};
use kvproto::metapb;
use protobuf::Message;
use rfstore::{
    RaftStoreRouter,
    store::{Callback, StoreMsg},
};
use tikv_util::future::paired_future_callback;

use super::{
    EncryptionMetaSyncLatestRequest, EncryptionMetaSyncLatestResponse, StatusContext, StatusServer,
    make_response,
};

#[derive(Debug)]
enum SyncLatestError {
    NotFound(String),
    BadRequest(String),
    PreconditionFailed(String),
    ServiceUnavailable(String),
    Internal(String),
}

impl SyncLatestError {
    fn status_code(&self) -> StatusCode {
        match self {
            SyncLatestError::NotFound(_) => StatusCode::NOT_FOUND,
            SyncLatestError::BadRequest(_) => StatusCode::BAD_REQUEST,
            SyncLatestError::PreconditionFailed(_) => StatusCode::PRECONDITION_FAILED,
            SyncLatestError::ServiceUnavailable(_) => StatusCode::SERVICE_UNAVAILABLE,
            SyncLatestError::Internal(_) => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }
}

impl std::fmt::Display for SyncLatestError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SyncLatestError::NotFound(msg)
            | SyncLatestError::BadRequest(msg)
            | SyncLatestError::PreconditionFailed(msg)
            | SyncLatestError::ServiceUnavailable(msg)
            | SyncLatestError::Internal(msg) => write!(f, "{}", msg),
        }
    }
}

#[derive(Debug)]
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

fn validate_master_key_equivalence(
    existing_meta: &kvenginepb::EncryptionMeta,
    new_meta: &kvenginepb::EncryptionMeta,
    encryption_key_manager: &cloud_encryption::EncryptionKeyManager,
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
    let mut mismatch = Vec::new();
    if old.get_vendor() != new.get_vendor() {
        mismatch.push("vendor");
    }
    if old.get_cmek_id() != new.get_cmek_id() {
        mismatch.push("cmek_id");
    }
    if old.get_region() != new.get_region() {
        mismatch.push("region");
    }
    if old.get_endpoint() != new.get_endpoint() {
        mismatch.push("endpoint");
    }
    if master_key_encryption_context(old) != master_key_encryption_context(new) {
        mismatch.push("encryption_context");
    }
    if old.get_ciphertext() != new.get_ciphertext() {
        mismatch.push("ciphertext");
    }

    if mismatch.is_empty() {
        return Ok(());
    }

    let old_master_key = encryption_key_manager
        .get_or_decrypt_master_key(existing_meta)
        .map_err(|e| {
            SyncLatestError::Internal(format!("failed to decrypt existing master key: {}", e))
        })?;
    let new_master_key = encryption_key_manager
        .get_or_decrypt_master_key(new_meta)
        .map_err(|e| {
            SyncLatestError::BadRequest(format!("failed to decrypt new master key: {}", e))
        })?;

    if old_master_key.export() == new_master_key.export() {
        Ok(())
    } else {
        Err(SyncLatestError::BadRequest(format!(
            "new encryption meta has incompatible master key: mismatch={:?}",
            mismatch
        )))
    }
}

impl StatusServer {
    pub(super) async fn sync_latest_encryption_meta(
        req: Request<Body>,
        ctx: StatusContext,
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

        let (shard, existing_meta) =
            match Self::get_shard_and_encryption_meta(&ctx.kvengine, &request) {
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

        let (new_meta_bytes, new_meta) = match Self::get_new_meta(&ctx.kvengine, &request).await {
            Ok(res) => res,
            Err(e) => return Ok(make_response(e.status_code(), e.to_string())),
        };

        let new_current_data_key_id = match Self::validate_new_meta(
            &request,
            existing_meta.as_ref(),
            &new_meta,
            ctx.kvengine.get_encryption_key_manager().as_ref(),
        ) {
            Ok(id) => id,
            Err(e) => return Ok(make_response(e.status_code(), e.to_string())),
        };

        if let Err(err) = Self::resolve_current_data_key(&ctx, &request, &new_meta) {
            return Ok(make_response(err.status_code(), err.to_string()));
        }

        let mut cs = kvengine::new_change_set(shard.id, shard.ver);
        cs.set_property_key(ENCRYPTION_META_KEY.to_string());
        cs.set_property_value(new_meta_bytes.to_vec());

        // Send ChangeSet through raftstore to fill request header correctly.
        let (cb, fut) = paired_future_callback();
        let callback = Callback::write(Box::new(move |res| {
            cb(res);
        }));
        ctx.router.send_store_msg(StoreMsg::ProposeEngineChangeSet {
            region_id: request.region_id,
            cs,
            expected_region_epoch: Some({
                let mut epoch = metapb::RegionEpoch::default();
                epoch.set_version(request.expected_region_version);
                epoch.set_conf_ver(request.expected_region_conf_ver);
                epoch
            }),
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
            if err.has_region_not_found() {
                return Ok(make_response(
                    StatusCode::NOT_FOUND,
                    format!("raft propose error: {}", err.get_message()),
                ));
            }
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

    fn resolve_current_data_key(
        ctx: &StatusContext,
        request: &EncryptionMetaSyncLatestRequest,
        meta: &kvenginepb::EncryptionMeta,
    ) -> Result<(), SyncLatestError> {
        probe_current_data_key_from_encryption_meta(
            ctx.kvengine.get_encryption_key_manager(),
            meta,
            request.keyspace_id,
        )
        .map(|_| ())
        .map_err(|err| Self::key_resolution_error(ctx.kvengine.get_engine_id(), request, meta, err))
    }

    fn key_resolution_error(
        store_id: u64,
        request: &EncryptionMetaSyncLatestRequest,
        meta: &kvenginepb::EncryptionMeta,
        err: EncryptionKeyError,
    ) -> SyncLatestError {
        let master_key = meta.get_master_key();
        let message = format!(
            "failed to resolve current data key: keyspace_id={}, region_id={}, store_id={}, vendor={}, cmek_id={}, reason={}",
            request.keyspace_id,
            request.region_id,
            store_id,
            master_key.get_vendor(),
            master_key.get_cmek_id(),
            err.reason_label(),
        );
        if err.is_retryable() {
            SyncLatestError::ServiceUnavailable(message)
        } else {
            SyncLatestError::BadRequest(message)
        }
    }

    fn validate_request(
        request: &EncryptionMetaSyncLatestRequest,
        shard: &Shard,
        existing_meta: Option<&kvenginepb::EncryptionMeta>,
    ) -> Result<SyncCheck, SyncLatestError> {
        Self::validate_request_with_keyspace_id(request, shard.range.keyspace_id, existing_meta)
    }

    fn validate_request_with_keyspace_id(
        request: &EncryptionMetaSyncLatestRequest,
        shard_keyspace_id: u32,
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
        if shard_keyspace_id != request.keyspace_id {
            return Err(SyncLatestError::BadRequest(format!(
                "region {} belongs to keyspace {}, not keyspace {}",
                request.region_id, shard_keyspace_id, request.keyspace_id
            )));
        }

        Self::validate_existing_meta_for_request(request, shard_keyspace_id, existing_meta)
    }

    fn validate_existing_meta_for_request(
        request: &EncryptionMetaSyncLatestRequest,
        shard_keyspace_id: u32,
        existing_meta: Option<&kvenginepb::EncryptionMeta>,
    ) -> Result<SyncCheck, SyncLatestError> {
        let Some(existing_meta) = existing_meta else {
            if request.current_file_id != 0 {
                return Err(SyncLatestError::PreconditionFailed(format!(
                    "no existing encryption meta in shard, expected current_file_id 0, got {}",
                    request.current_file_id
                )));
            }
            return Ok(SyncCheck::ReadyToSync);
        };

        let current_file_id = existing_meta.get_current().get_file_id();

        if current_file_id == request.next_file_id {
            return Ok(SyncCheck::AlreadySynced {
                file_id: current_file_id,
                data_key_id: existing_meta.get_current().get_data_key_id(),
            });
        }

        if existing_meta.get_keyspace_id() != request.keyspace_id {
            info!(
                "[CMEK] sync_latest_encryption_meta: existing encryption meta belongs to another keyspace; allow first sync after restore";
                "region_id" => request.region_id,
                "shard_keyspace_id" => shard_keyspace_id,
                "request_keyspace_id" => request.keyspace_id,
                "existing_meta_keyspace_id" => existing_meta.get_keyspace_id(),
                "existing_meta_file_id" => current_file_id,
                "request_current_file_id" => request.current_file_id,
                "request_next_file_id" => request.next_file_id,
            );
            return Ok(SyncCheck::ReadyToSync);
        }

        if current_file_id != request.current_file_id {
            return Err(SyncLatestError::PreconditionFailed(format!(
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
        encryption_key_manager: &cloud_encryption::EncryptionKeyManager,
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

            validate_master_key_equivalence(existing_meta, new_meta, encryption_key_manager)?;
        }

        Ok(new_current_data_key_id)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use cloud_encryption::{
        EncryptionKeyManager, KeyspaceEncryptionConfig, MasterKeyConfig,
        master_key_encryption_context, set_master_key_encryption_context,
    };
    use futures::executor::block_on;
    use kvenginepb::{EncryptionEpoch, MasterKey};

    use super::*;

    fn request_with_ids(
        keyspace_id: u32,
        region_id: u64,
        current_file_id: u64,
        next_file_id: u64,
    ) -> EncryptionMetaSyncLatestRequest {
        EncryptionMetaSyncLatestRequest {
            keyspace_id,
            region_id,
            current_file_id,
            next_file_id,
            expected_region_version: 3,
            expected_region_conf_ver: 4,
        }
    }

    fn build_meta(keyspace_id: u32, file_id: u64, data_key_id: u32) -> kvenginepb::EncryptionMeta {
        let mut meta = kvenginepb::EncryptionMeta::default();
        meta.set_keyspace_id(keyspace_id);
        let mut current = EncryptionEpoch::default();
        current.set_file_id(file_id);
        current.set_data_key_id(data_key_id);
        meta.set_current(current);
        meta
    }

    fn sample_encryption_cfg(cmek_id: &str) -> KeyspaceEncryptionConfig {
        KeyspaceEncryptionConfig {
            enabled: true,
            cmek_id: Some(cmek_id.to_string()),
            vendor: Some("test".to_string()),
            region: Some("us-west-2".to_string()),
            endpoint: Some("endpoint-a".to_string()),
            encryption_context: BTreeMap::from([(
                "ExternalId".to_string(),
                "customer-42".to_string(),
            )]),
            ..Default::default()
        }
    }

    fn switched_meta(
        base_meta: &kvenginepb::EncryptionMeta,
        encryption_key_manager: &EncryptionKeyManager,
        file_id: u64,
        cmek_id: &str,
        endpoint: &str,
    ) -> kvenginepb::EncryptionMeta {
        let old_master_key = encryption_key_manager
            .get_or_decrypt_master_key(base_meta)
            .unwrap();
        let old_master_key_plaintext = old_master_key.export();
        let encryption_context = master_key_encryption_context(base_meta.get_master_key());
        let new_master_key_cfg = MasterKeyConfig {
            key_id: cmek_id.to_string(),
            vendor: "test".to_string(),
            region: "us-east-1".to_string(),
            endpoint: endpoint.to_string(),
            cipher_text: String::new(),
            encryption_context: encryption_context.clone(),
        };
        let encrypted_master_key =
            block_on(new_master_key_cfg.rewrap_master_key(old_master_key_plaintext.as_ref()))
                .unwrap();

        let mut meta = base_meta.clone();
        let mut current = meta.get_current().clone();
        current.set_file_id(file_id);
        meta.set_current(current);

        let mut master_key = kvenginepb::MasterKey::default();
        master_key.set_cmek_id(cmek_id.to_string());
        master_key.set_vendor("test".to_string());
        master_key.set_region("us-east-1".to_string());
        master_key.set_endpoint(endpoint.to_string());
        master_key.set_ciphertext(encrypted_master_key.to_vec());
        set_master_key_encryption_context(&mut master_key, &encryption_context);
        meta.set_master_key(master_key);
        meta
    }

    #[test]
    fn test_validate_request_allows_restored_meta_for_sync_latest() {
        let request = request_with_ids(42, 100, 10, 30);
        let existing_meta = build_meta(7, 20, 99);

        let check = StatusServer::validate_request_with_keyspace_id(
            &request,
            request.keyspace_id,
            Some(&existing_meta),
        )
        .expect("restored meta should be allowed");

        assert!(matches!(check, SyncCheck::ReadyToSync));
    }

    #[test]
    fn test_validate_request_returns_precondition_failed_when_no_existing_meta_mismatches() {
        let request = request_with_ids(7, 11, 9, 10);
        let err = StatusServer::validate_request_with_keyspace_id(&request, 7, None).unwrap_err();
        assert!(matches!(err, SyncLatestError::PreconditionFailed(_)));
        assert_eq!(err.status_code(), StatusCode::PRECONDITION_FAILED);
    }

    #[test]
    fn test_validate_request_returns_precondition_failed_when_current_file_id_mismatches() {
        let request = request_with_ids(7, 11, 9, 10);
        let existing_meta = build_meta(7, 8, 99);
        let err =
            StatusServer::validate_request_with_keyspace_id(&request, 7, Some(&existing_meta))
                .unwrap_err();
        assert!(matches!(err, SyncLatestError::PreconditionFailed(_)));
        assert_eq!(err.status_code(), StatusCode::PRECONDITION_FAILED);
    }

    #[test]
    fn test_key_resolution_error_preserves_retry_semantics_and_safe_context() {
        let request = request_with_ids(7, 11, 9, 10);
        let mut meta = build_meta(7, 10, 99);
        let mut master_key = MasterKey::default();
        master_key.set_vendor("aws".to_string());
        master_key.set_cmek_id("test-cmk".to_string());
        master_key.set_ciphertext(b"secret-ciphertext".to_vec());
        meta.set_master_key(master_key);

        let retryable = StatusServer::key_resolution_error(
            42,
            &request,
            &meta,
            EncryptionKeyError::MasterKeyUnavailable("transient".to_string()),
        );
        assert_eq!(retryable.status_code(), StatusCode::SERVICE_UNAVAILABLE);
        let message = retryable.to_string();
        assert!(message.contains("keyspace_id=7"));
        assert!(message.contains("region_id=11"));
        assert!(message.contains("store_id=42"));
        assert!(message.contains("vendor=aws"));
        assert!(message.contains("cmek_id=test-cmk"));
        assert!(!message.contains("secret-ciphertext"));

        let non_retryable = StatusServer::key_resolution_error(
            42,
            &request,
            &meta,
            EncryptionKeyError::UnsupportedVendor("unknown".to_string()),
        );
        assert_eq!(non_retryable.status_code(), StatusCode::BAD_REQUEST);
    }

    #[test]
    fn test_validate_new_meta_accepts_equivalent_master_key_plaintext() {
        let encryption_key_manager = EncryptionKeyManager::new();
        let request = request_with_ids(42, 1, 100, 101);
        let existing_meta = block_on(rfstore::store::worker::build_encryption_meta(
            request.keyspace_id,
            request.current_file_id,
            &sample_encryption_cfg("cmek-a"),
            encryption_key_manager.get_runtime(),
        ))
        .unwrap();
        let new_meta = switched_meta(
            &existing_meta,
            &encryption_key_manager,
            request.next_file_id,
            "cmek-b",
            "endpoint-b",
        );

        let data_key_id = StatusServer::validate_new_meta(
            &request,
            Some(&existing_meta),
            &new_meta,
            &encryption_key_manager,
        )
        .unwrap();

        assert_eq!(data_key_id, existing_meta.get_current().get_data_key_id());
    }

    #[test]
    fn test_validate_new_meta_rejects_different_master_key_plaintext() {
        let encryption_key_manager = EncryptionKeyManager::new();
        let request = request_with_ids(42, 1, 100, 101);
        let existing_meta = block_on(rfstore::store::worker::build_encryption_meta(
            request.keyspace_id,
            request.current_file_id,
            &sample_encryption_cfg("cmek-a"),
            encryption_key_manager.get_runtime(),
        ))
        .unwrap();
        let mut new_meta = block_on(rfstore::store::worker::build_encryption_meta(
            request.keyspace_id,
            request.next_file_id,
            &sample_encryption_cfg("cmek-b"),
            encryption_key_manager.get_runtime(),
        ))
        .unwrap();
        for (&data_key_id, data_key) in existing_meta.get_data_keys().iter() {
            new_meta
                .mut_data_keys()
                .insert(data_key_id, data_key.clone());
        }
        let mut current = existing_meta.get_current().clone();
        current.set_file_id(request.next_file_id);
        new_meta.set_current(current);

        let err = StatusServer::validate_new_meta(
            &request,
            Some(&existing_meta),
            &new_meta,
            &encryption_key_manager,
        )
        .unwrap_err();

        assert_eq!(err.status_code(), StatusCode::BAD_REQUEST);
        assert!(
            err.to_string()
                .contains("new encryption meta has incompatible master key")
        );
    }
}
