// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;

use hyper::StatusCode;
use pd_client::PdClient;
use protobuf::Message;
use serde_derive::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EncryptionMetaGenRequest {
    pub keyspace_id: u32,
    pub region_id: u64,
    #[serde(flatten)]
    pub mode: EncryptionMetaGenMode,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum EncryptionMetaGenMode {
    RotateDataKey {
        #[serde(skip_serializing_if = "Option::is_none")]
        max_data_key_age: Option<u64>,
    },
    EnableCmek {
        cmek_id: String,
        vendor: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        region: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        endpoint: Option<String>,
    },
    ChangeCmek {
        cmek_id: String,
        vendor: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        region: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        endpoint: Option<String>,
    },
}

impl Default for EncryptionMetaGenMode {
    fn default() -> Self {
        EncryptionMetaGenMode::RotateDataKey {
            max_data_key_age: None,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EncryptionMetaGenResponse {
    pub file_id: u64,
    pub data_key_id: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub new_data_key_generated: Option<bool>,
}

pub enum DeriveResult {
    /// New meta needs to be uploaded to S3.
    NewMeta {
        meta: kvenginepb::EncryptionMeta,
        file_id: u64,
        data_key_id: u32,
        new_data_key_generated: Option<bool>,
    },
    /// Rotation skipped due to max_data_key_age check.
    Skipped { file_id: u64, data_key_id: u32 },
}

/// Error during meta derivation, with HTTP status code.
#[derive(Debug, Clone, thiserror::Error)]
pub enum DeriveError {
    #[error("not found: {0}")]
    NotFound(String),

    #[error("bad request: {0}")]
    BadRequest(String),

    #[error("conflict: {0}")]
    Conflict(String),

    #[error("internal error: {0}")]
    Internal(String),
}

impl DeriveError {
    pub fn status_code(&self) -> StatusCode {
        match self {
            DeriveError::NotFound(_) => StatusCode::NOT_FOUND,
            DeriveError::BadRequest(_) => StatusCode::BAD_REQUEST,
            DeriveError::Conflict(_) => StatusCode::CONFLICT,
            DeriveError::Internal(_) => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }
}

/// Parse encryption meta from bytes and validate keyspace_id.
/// Returns None if existing_meta_bytes is None.
pub fn parse_and_validate_meta(
    existing_meta_bytes: Option<bytes::Bytes>,
    keyspace_id: u32,
) -> Result<Option<kvenginepb::EncryptionMeta>, DeriveError> {
    let Some(bytes) = existing_meta_bytes else {
        return Ok(None);
    };

    let mut meta = kvenginepb::EncryptionMeta::default();
    meta.merge_from_bytes(&bytes)
        .map_err(|e| DeriveError::Internal(format!("failed to parse encryption meta: {}", e)))?;

    if meta.keyspace_id != keyspace_id {
        return Err(DeriveError::BadRequest(format!(
            "keyspace_id mismatch: request={}, meta={}",
            keyspace_id, meta.keyspace_id
        )));
    }

    Ok(Some(meta))
}

pub async fn derive_rotate_data_key(
    existing_meta: Option<kvenginepb::EncryptionMeta>,
    max_data_key_age: Option<u64>,
    encryption_key_manager: &cloud_encryption::EncryptionKeyManager,
    pd_client: &Arc<dyn PdClient>,
) -> Result<DeriveResult, DeriveError> {
    let mut meta = existing_meta
        .ok_or_else(|| DeriveError::NotFound("encryption meta not found in shard".into()))?;

    // Check max_data_key_age: skip rotation if current key is not old enough
    if let Some(max_age) = max_data_key_age {
        let current_created_at = meta.get_current().get_created_at();
        let now = tikv_util::time::UnixSecs::now().into_inner();
        let age = now.saturating_sub(current_created_at);
        if age < max_age {
            return Ok(DeriveResult::Skipped {
                file_id: meta.get_current().get_file_id(),
                data_key_id: meta.get_current().get_data_key_id(),
            });
        }
    }

    let master_key = encryption_key_manager
        .get_or_decrypt_master_key(&meta)
        .map_err(|e| DeriveError::Internal(format!("failed to decrypt master key: {}", e)))?;

    // Generate new data key with unique ID check
    const MAX_KEY_GEN_ATTEMPTS: u32 = 100;
    let new_data_key = {
        let mut attempts = 0;
        loop {
            let key = master_key.generate_encryption_key();
            if !meta.get_data_keys().contains_key(&key.get_key_id()) {
                break key;
            }
            attempts += 1;
            if attempts >= MAX_KEY_GEN_ATTEMPTS {
                return Err(DeriveError::Internal(
                    "failed to generate unique data key ID after max attempts".into(),
                ));
            }
        }
    };

    let mut data_key = kvenginepb::DataKey::new();
    data_key.set_ciphertext(new_data_key.export());
    meta.mut_data_keys()
        .insert(new_data_key.get_key_id(), data_key);

    let old_epoch = meta.get_current().clone();
    meta.mut_history().push(old_epoch);

    let file_id = pd_client
        .batch_get_tso(1)
        .await
        .map_err(|e| DeriveError::Internal(format!("failed to get tso: {}", e)))?
        .into_inner();

    let mut current = kvenginepb::EncryptionEpoch::default();
    current.set_file_id(file_id);
    current.set_data_key_id(new_data_key.get_key_id());
    current.set_created_at(tikv_util::time::UnixSecs::now().into_inner());
    meta.set_current(current);

    Ok(DeriveResult::NewMeta {
        meta,
        file_id,
        data_key_id: new_data_key.get_key_id(),
        new_data_key_generated: Some(true),
    })
}

pub async fn derive_enable_cmek(
    existing_meta: Option<kvenginepb::EncryptionMeta>,
    keyspace_id: u32,
    cmek_id: String,
    vendor: String,
    region: Option<String>,
    endpoint: Option<String>,
    encryption_key_manager: &cloud_encryption::EncryptionKeyManager,
    pd_client: &Arc<dyn PdClient>,
) -> Result<DeriveResult, DeriveError> {
    // Check if shard already has encryption meta
    if existing_meta.is_some() {
        return Err(DeriveError::Conflict(
            "encryption meta already exists for this shard".into(),
        ));
    }

    // Build encryption config
    let encryption_cfg = cloud_encryption::KeyspaceEncryptionConfig {
        enabled: true,
        cmek_id: Some(cmek_id),
        vendor: Some(vendor),
        region,
        endpoint,
    };

    let file_id = pd_client
        .batch_get_tso(1)
        .await
        .map_err(|e| DeriveError::Internal(format!("failed to get tso: {}", e)))?
        .into_inner();

    // Build encryption meta using the rfstore helper
    let rt = encryption_key_manager.get_runtime().clone();
    let meta =
        rfstore::store::worker::build_encryption_meta(keyspace_id, file_id, &encryption_cfg, &rt)
            .await
            .map_err(|e| {
                DeriveError::Internal(format!("failed to build encryption meta: {}", e))
            })?;

    let data_key_id = meta.get_current().get_data_key_id();

    Ok(DeriveResult::NewMeta {
        meta,
        file_id,
        data_key_id,
        new_data_key_generated: None,
    })
}

pub async fn derive_change_cmek(
    existing_meta: Option<kvenginepb::EncryptionMeta>,
    cmek_id: String,
    vendor: String,
    region: Option<String>,
    endpoint: Option<String>,
    encryption_key_manager: &cloud_encryption::EncryptionKeyManager,
    pd_client: &Arc<dyn PdClient>,
) -> Result<DeriveResult, DeriveError> {
    let mut meta = existing_meta
        .ok_or_else(|| DeriveError::NotFound("encryption meta not found in shard".into()))?;

    if !meta.has_master_key() || meta.get_master_key().get_ciphertext().is_empty() {
        return Err(DeriveError::BadRequest(
            "encryption meta missing master key ciphertext".into(),
        ));
    }
    if !meta.has_current() {
        return Err(DeriveError::BadRequest(
            "encryption meta missing current epoch".into(),
        ));
    }

    let current_master_key = meta.get_master_key();
    let src_vendor = current_master_key
        .get_vendor()
        .parse::<cloud_encryption::KmsVendor>()
        .map_err(|_| {
            DeriveError::BadRequest(format!(
                "unsupported existing KMS vendor: {}",
                current_master_key.get_vendor()
            ))
        })?;
    let dst_vendor = vendor
        .parse::<cloud_encryption::KmsVendor>()
        .map_err(|_| DeriveError::BadRequest(format!("unsupported KMS vendor: {}", vendor)))?;
    if src_vendor != dst_vendor {
        return Err(DeriveError::BadRequest(format!(
            "cannot change KMS vendor: {} -> {}",
            current_master_key.get_vendor(),
            vendor
        )));
    }

    let region = region.unwrap_or_else(|| current_master_key.get_region().to_owned());
    let endpoint = endpoint.unwrap_or_else(|| current_master_key.get_endpoint().to_owned());

    let src_cfg = cloud_encryption::MasterKeyConfig {
        cipher_text: base64::encode(current_master_key.get_ciphertext()),
        key_id: current_master_key.get_cmek_id().to_owned(),
        vendor: current_master_key.get_vendor().to_owned(),
        region: current_master_key.get_region().to_owned(),
        endpoint: current_master_key.get_endpoint().to_owned(),
    };
    let dst_cfg = cloud_encryption::MasterKeyConfig {
        cipher_text: String::new(),
        key_id: cmek_id.clone(),
        vendor: vendor.clone(),
        region: region.clone(),
        endpoint: endpoint.clone(),
    };

    let rt = encryption_key_manager.get_runtime().clone();
    let encrypted_master_key = rt
        .spawn(async move { src_cfg.reencrypt_to(&dst_cfg).await })
        .await
        .map_err(|e| DeriveError::Internal(format!("tokio join error: {}", e)))?
        .map_err(|e| DeriveError::Internal(format!("failed to re-encrypt master key: {}", e)))?;

    let file_id = pd_client
        .batch_get_tso(1)
        .await
        .map_err(|e| DeriveError::Internal(format!("failed to get tso: {}", e)))?
        .into_inner();

    let old_epoch = meta.get_current().clone();
    let data_key_id = old_epoch.get_data_key_id();

    meta.mut_history().push(old_epoch);

    let mut current = kvenginepb::EncryptionEpoch::default();
    current.set_file_id(file_id);
    current.set_data_key_id(data_key_id);
    current.set_created_at(tikv_util::time::UnixSecs::now().into_inner());
    meta.set_current(current);

    let mut master_key = kvenginepb::MasterKey::default();
    master_key.set_vendor(vendor);
    master_key.set_cmek_id(cmek_id);
    master_key.set_region(region);
    master_key.set_endpoint(endpoint);
    master_key.set_ciphertext(encrypted_master_key.into_inner());
    meta.set_master_key(master_key);

    Ok(DeriveResult::NewMeta {
        meta,
        file_id,
        data_key_id,
        new_data_key_generated: None,
    })
}
