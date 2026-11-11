// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{collections::BTreeMap, sync::Arc};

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
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        encryption_context: BTreeMap<String, String>,
    },
    SwitchCmek {
        cmek_id: String,
        vendor: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        region: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        endpoint: Option<String>,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        encryption_context: BTreeMap<String, String>,
    },
}

impl Default for EncryptionMetaGenMode {
    fn default() -> Self {
        EncryptionMetaGenMode::RotateDataKey {
            max_data_key_age: None,
        }
    }
}

impl EncryptionMetaGenMode {
    /// Checks request-supplied KMS targets before accessing key material.
    /// Empty endpoints use the vendor's normal deployment configuration.
    pub fn validate_kms_target(
        &self,
        security_config: &security::SecurityConfig,
    ) -> Result<(), DeriveError> {
        let (vendor, region, endpoint) = match self {
            Self::RotateDataKey { .. } => return Ok(()),
            Self::EnableCmek {
                vendor,
                region,
                endpoint,
                ..
            }
            | Self::SwitchCmek {
                vendor,
                region,
                endpoint,
                ..
            } => (vendor, region, endpoint),
        };
        if vendor.parse::<cloud_encryption::KmsVendor>().ok()
            == Some(cloud_encryption::KmsVendor::Test)
        {
            return Ok(());
        }
        let region = region.as_deref().unwrap_or_default();
        // Regions can be interpolated into vendor endpoint URLs. Reject URL
        // delimiters even when the caller leaves endpoint selection to the SDK.
        if !region.is_empty() && !cloud::kms::is_valid_region(region) {
            return Err(DeriveError::BadRequest("invalid KMS region".to_owned()));
        }
        let endpoint = endpoint.as_deref().unwrap_or_default();
        if !endpoint.is_empty()
            && !security_config.trusted_kms_endpoints.iter().any(|target| {
                target.vendor.eq_ignore_ascii_case(vendor)
                    && target.region == region
                    && target.endpoint == endpoint
            })
        {
            return Err(DeriveError::BadRequest(
                "KMS target is not listed in security.trusted-kms-endpoints".to_owned(),
            ));
        }
        Ok(())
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
    #[error("bad request: {0}")]
    BadRequest(String),

    #[error("not found: {0}")]
    NotFound(String),

    #[error("conflict: {0}")]
    Conflict(String),

    #[error("internal error: {0}")]
    Internal(String),
}

impl DeriveError {
    pub fn status_code(&self) -> StatusCode {
        match self {
            DeriveError::BadRequest(_) => StatusCode::BAD_REQUEST,
            DeriveError::NotFound(_) => StatusCode::NOT_FOUND,
            DeriveError::Conflict(_) => StatusCode::CONFLICT,
            DeriveError::Internal(_) => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }
}

/// Parse encryption meta from bytes.
/// Returns None if existing_meta_bytes is None.
pub fn parse_existing_meta(
    existing_meta_bytes: Option<bytes::Bytes>,
) -> Result<Option<kvenginepb::EncryptionMeta>, DeriveError> {
    let Some(bytes) = existing_meta_bytes else {
        return Ok(None);
    };

    let mut meta = kvenginepb::EncryptionMeta::default();
    meta.merge_from_bytes(&bytes)
        .map_err(|e| DeriveError::Internal(format!("failed to parse encryption meta: {}", e)))?;

    Ok(Some(meta))
}

pub async fn derive_rotate_data_key(
    existing_meta: Option<kvenginepb::EncryptionMeta>,
    keyspace_id: u32,
    max_data_key_age: Option<u64>,
    encryption_key_manager: &cloud_encryption::EncryptionKeyManager,
    pd_client: &Arc<dyn PdClient>,
) -> Result<DeriveResult, DeriveError> {
    let mut meta = existing_meta
        .ok_or_else(|| DeriveError::NotFound("encryption meta not found in shard".into()))?;
    // The shard range has already been validated against the request keyspace,
    // so the generated meta should always follow the request keyspace_id.
    meta.keyspace_id = keyspace_id;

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

    // Generate a v2 data key and bind the logical key ID stored in EncryptionMeta.
    const MAX_KEY_GEN_ATTEMPTS: u32 = 100;
    let (new_data_key, data_key_id) = {
        let mut attempts = 0;
        loop {
            let data_key_id = cloud_encryption::generate_data_key_id();
            if !meta.get_data_keys().contains_key(&data_key_id) {
                let key = master_key
                    .generate_encryption_key_v2()
                    .with_key_id(data_key_id)
                    .map_err(|e| {
                        DeriveError::Internal(format!("failed to bind data key id: {}", e))
                    })?;
                break (key, data_key_id);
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
    meta.mut_data_keys().insert(data_key_id, data_key);

    let old_epoch = meta.get_current().clone();
    meta.mut_history().push(old_epoch);

    let file_id = pd_client
        .batch_get_tso(1)
        .await
        .map_err(|e| DeriveError::Internal(format!("failed to get tso: {}", e)))?
        .into_inner();

    let mut current = kvenginepb::EncryptionEpoch::default();
    current.set_file_id(file_id);
    current.set_data_key_id(data_key_id);
    current.set_created_at(tikv_util::time::UnixSecs::now().into_inner());
    meta.set_current(current);

    Ok(DeriveResult::NewMeta {
        meta,
        file_id,
        data_key_id,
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
    encryption_context: BTreeMap<String, String>,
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
    let encryption_cfg = cloud_encryption::KeyspaceEncryptionConfig::enabled(
        Some(cmek_id),
        Some(vendor),
        region,
        endpoint,
        encryption_context,
    );

    let file_id = pd_client
        .batch_get_tso(1)
        .await
        .map_err(|e| DeriveError::Internal(format!("failed to get tso: {}", e)))?
        .into_inner();

    // Build encryption meta using the rfstore helper
    let rt = encryption_key_manager.get_runtime();
    let meta =
        rfstore::store::worker::build_encryption_meta(keyspace_id, file_id, &encryption_cfg, rt)
            .await
            .map_err(|e| {
                DeriveError::Internal(format!("failed to build encryption meta: {:#}", e))
            })?;

    let data_key_id = meta.get_current().get_data_key_id();

    Ok(DeriveResult::NewMeta {
        meta,
        file_id,
        data_key_id,
        new_data_key_generated: None,
    })
}

pub async fn derive_switch_cmek(
    existing_meta: Option<kvenginepb::EncryptionMeta>,
    keyspace_id: u32,
    cmek_id: String,
    vendor: String,
    region: Option<String>,
    endpoint: Option<String>,
    encryption_context: BTreeMap<String, String>,
    encryption_key_manager: &cloud_encryption::EncryptionKeyManager,
    pd_client: &Arc<dyn PdClient>,
) -> Result<DeriveResult, DeriveError> {
    let mut meta = existing_meta
        .ok_or_else(|| DeriveError::NotFound("encryption meta not found in shard".into()))?;
    // The shard range has already been validated against the request keyspace,
    // so the generated meta should always follow the request keyspace_id.
    meta.keyspace_id = keyspace_id;
    if !meta.has_master_key() {
        return Err(DeriveError::Internal(
            "existing encryption meta missing master_key".into(),
        ));
    }

    let old_master_key = encryption_key_manager
        .get_or_decrypt_master_key(&meta)
        .map_err(|e| DeriveError::Internal(format!("failed to decrypt master key: {}", e)))?;

    let new_master_key_cfg = cloud_encryption::MasterKeyConfig {
        key_id: cmek_id.clone(),
        vendor: vendor.clone(),
        region: region.clone().unwrap_or_default(),
        endpoint: endpoint.clone().unwrap_or_default(),
        cipher_text: String::new(),
        encryption_context: encryption_context.clone(),
    };
    let encrypted_master_key = new_master_key_cfg
        .rewrap_master_key(&old_master_key)
        .await
        .map_err(|e| {
            DeriveError::Internal(format!("failed to encrypt master key with new CMEK: {}", e))
        })?;

    let old_epoch = meta.get_current().clone();
    meta.mut_history().push(old_epoch.clone());

    let file_id = pd_client
        .batch_get_tso(1)
        .await
        .map_err(|e| DeriveError::Internal(format!("failed to get tso: {}", e)))?
        .into_inner();

    let mut current = old_epoch;
    current.set_file_id(file_id);
    meta.set_current(current);

    let mut master_key = kvenginepb::MasterKey::default();
    master_key.set_cmek_id(cmek_id);
    master_key.set_vendor(vendor);
    if let Some(region) = region {
        master_key.set_region(region);
    }
    if let Some(endpoint) = endpoint {
        master_key.set_endpoint(endpoint);
    }
    master_key.set_ciphertext(encrypted_master_key.to_vec());
    cloud_encryption::set_master_key_encryption_context(&mut master_key, &encryption_context);
    meta.set_master_key(master_key);

    Ok(DeriveResult::NewMeta {
        file_id,
        data_key_id: meta.get_current().get_data_key_id(),
        meta,
        new_data_key_generated: None,
    })
}
