// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{collections::HashSet, sync::Arc};

use cloud_encryption::master_key_encryption_context;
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
    Conflict(String),
    PreconditionFailed(String),
    Internal(String),
}

impl SyncLatestError {
    fn status_code(&self) -> StatusCode {
        match self {
            SyncLatestError::NotFound(_) => StatusCode::NOT_FOUND,
            SyncLatestError::BadRequest(_) => StatusCode::BAD_REQUEST,
            SyncLatestError::Conflict(_) => StatusCode::CONFLICT,
            SyncLatestError::PreconditionFailed(_) => StatusCode::PRECONDITION_FAILED,
            SyncLatestError::Internal(_) => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }
}

impl std::fmt::Display for SyncLatestError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SyncLatestError::NotFound(msg)
            | SyncLatestError::BadRequest(msg)
            | SyncLatestError::Conflict(msg)
            | SyncLatestError::PreconditionFailed(msg)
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

/// Validates that retained data keys preserve their ciphertext and that only
/// explicitly authorized data keys are removed.
fn validate_data_keys_subset(
    old_meta: &kvenginepb::EncryptionMeta,
    new_meta: &kvenginepb::EncryptionMeta,
    allowed_removals: &HashSet<u32>,
) -> Result<(), DataKeysValidationError> {
    let mut err = DataKeysValidationError {
        missing: Vec::new(),
        ciphertext_mismatch: Vec::new(),
    };

    for (&key_id, old_key) in old_meta.get_data_keys().iter() {
        match new_meta.get_data_keys().get(&key_id) {
            None if allowed_removals.contains(&key_id) => {}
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

fn validate_retirement_fence(
    existing_meta: Option<&kvenginepb::EncryptionMeta>,
    new_meta: &kvenginepb::EncryptionMeta,
    retiring_data_key_ids: &[u32],
) -> Result<(), SyncLatestError> {
    let new_current_data_key_id = new_meta.get_current().get_data_key_id();
    if retiring_data_key_ids
        .binary_search(&new_current_data_key_id)
        .is_ok()
    {
        return Err(SyncLatestError::PreconditionFailed(format!(
            "new encryption meta selects retiring data key {} as current",
            new_current_data_key_id
        )));
    }

    for data_key_id in retiring_data_key_ids {
        let existed =
            existing_meta.is_some_and(|meta| meta.get_data_keys().contains_key(data_key_id));
        let remains = new_meta.get_data_keys().contains_key(data_key_id);
        if !existed && remains {
            return Err(SyncLatestError::PreconditionFailed(format!(
                "new encryption meta reintroduces retired data key {}",
                data_key_id
            )));
        }
        if existed
            && !remains
            && !new_meta
                .get_history()
                .iter()
                .any(|epoch| epoch.get_data_key_id() == *data_key_id)
        {
            return Err(SyncLatestError::PreconditionFailed(format!(
                "new encryption meta removes data key {} without retaining its ID in history",
                data_key_id
            )));
        }
    }
    Ok(())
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

        let removed_data_key_ids = existing_meta
            .as_ref()
            .map(|existing_meta| {
                existing_meta
                    .get_data_keys()
                    .keys()
                    .filter(|key_id| !new_meta.get_data_keys().contains_key(key_id))
                    .copied()
                    .collect::<HashSet<_>>()
            })
            .unwrap_or_default();
        let new_current_data_key_id = match Self::validate_new_meta(
            &request,
            existing_meta.as_ref(),
            &new_meta,
            &removed_data_key_ids,
        ) {
            Ok(id) => id,
            Err(e) => return Ok(make_response(e.status_code(), e.to_string())),
        };
        let Some(retiring_data_key_ids) = shard.retiring_data_key_ids() else {
            return Ok(make_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "region has an invalid data-key retirement property",
            ));
        };
        if let Err(err) =
            validate_retirement_fence(existing_meta.as_ref(), &new_meta, &retiring_data_key_ids)
        {
            return Ok(make_response(err.status_code(), err.to_string()));
        }
        if let Err(err) =
            Self::validate_data_key_removals(&ctx.kvengine, &shard, &removed_data_key_ids).await
        {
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
        allowed_removals: &HashSet<u32>,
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
            if let Err(err) = validate_data_keys_subset(existing_meta, new_meta, allowed_removals) {
                return Err(SyncLatestError::BadRequest(format!(
                    "new encryption meta has incompatible data keys: missing={:?}, ciphertext_mismatch={:?}",
                    err.missing, err.ciphertext_mismatch
                )));
            }

            validate_master_key_match(existing_meta, new_meta)?;
        }

        Ok(new_current_data_key_id)
    }

    async fn validate_data_key_removals(
        engine: &kvengine::Engine,
        shard: &Shard,
        removed_data_key_ids: &HashSet<u32>,
    ) -> Result<(), SyncLatestError> {
        for data_key_id in removed_data_key_ids {
            if !shard.is_data_key_retiring(*data_key_id) {
                return Err(SyncLatestError::PreconditionFailed(format!(
                    "data key {} cannot be removed because region {} has no active retirement fence",
                    data_key_id, shard.id
                )));
            }
            let usage = engine
                .inspect_data_key_usage(shard.id, *data_key_id)
                .await
                .map_err(|err| {
                    SyncLatestError::Conflict(format!(
                        "failed to inspect data key {} in region {}: {}",
                        data_key_id, shard.id, err
                    ))
                })?;
            if usage.current_data_key_id == Some(*data_key_id) || !usage.is_complete() {
                return Err(SyncLatestError::PreconditionFailed(format!(
                    "data key {} still has live references in region {}: files={}, bytes={}, uninspected_files={}",
                    data_key_id,
                    shard.id,
                    usage.referenced_file_count(),
                    usage.referenced_bytes(),
                    usage.uninspected_files,
                )));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use kvenginepb::EncryptionEpoch;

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
    fn test_validate_data_keys_subset_allows_only_authorized_removals() {
        let mut existing = build_meta(7, 8, 1);
        existing.mut_data_keys().insert(1, Default::default());
        existing.mut_data_keys().insert(2, Default::default());
        let mut new = existing.clone();
        new.mut_data_keys().remove(&2);

        let err = validate_data_keys_subset(&existing, &new, &HashSet::new()).unwrap_err();
        assert_eq!(err.missing, vec![2]);
        validate_data_keys_subset(&existing, &new, &HashSet::from([2])).unwrap();
    }

    #[test]
    fn test_validate_retirement_fence_rejects_current_and_reintroduced_ids() {
        let mut existing = build_meta(7, 8, 1);
        existing.mut_data_keys().insert(1, Default::default());
        existing.mut_data_keys().insert(2, Default::default());

        let mut current_is_retiring = existing.clone();
        current_is_retiring.mut_current().set_data_key_id(2);
        assert!(matches!(
            validate_retirement_fence(Some(&existing), &current_is_retiring, &[2]),
            Err(SyncLatestError::PreconditionFailed(_))
        ));

        let mut pruned_without_history = existing.clone();
        pruned_without_history.mut_data_keys().remove(&2);
        assert!(matches!(
            validate_retirement_fence(Some(&existing), &pruned_without_history, &[2]),
            Err(SyncLatestError::PreconditionFailed(_))
        ));

        let mut pruned = pruned_without_history;
        let mut retired_epoch = EncryptionEpoch::default();
        retired_epoch.set_data_key_id(2);
        pruned.mut_history().push(retired_epoch);
        let mut reintroduced = pruned.clone();
        reintroduced.mut_data_keys().insert(2, Default::default());
        assert!(matches!(
            validate_retirement_fence(Some(&pruned), &reintroduced, &[2]),
            Err(SyncLatestError::PreconditionFailed(_))
        ));

        validate_retirement_fence(Some(&existing), &existing, &[2]).unwrap();
        validate_retirement_fence(Some(&existing), &pruned, &[2]).unwrap();
    }
}
