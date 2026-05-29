// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

mod metrics;

use std::{
    cmp,
    collections::BTreeMap,
    hash::Hasher,
    ops::Deref,
    sync::{Arc, Mutex, RwLock},
    time::Duration,
};

use bytes::Buf;
use cloud::{error::KmsError, KmsProvider};
use dashmap::{DashMap, DashSet};
use derive_more::Deref;
use fxhash::FxHasher;
use hmac::{Hmac, Mac, NewMac};
use kvenginepb::EncryptionMeta;
use openssl::{
    symm,
    symm::{Cipher, Crypter, Mode},
};
use rand::RngCore;
use serde_derive::{Deserialize, Serialize};
use strum::{Display, EnumString};
use thiserror::Error;
use tikv_util::{defer, info, time::Instant, warn, AsyncSafeRuntime};
use zeroize::Zeroize;

use crate::metrics::*;

type Hmac256 = Hmac<sha2::Sha256>;

// Legacy encryption key format (used in serverless).
// - Exports a 64-byte encryption key.
// - At runtime, this is reduced to a 32-byte data key using HMAC-SHA256.
// - Encoded with data format = 0.
pub const KEY_TYPE_AES_256_CTR_LEGACY: u8 = 1;
const KEY_EXPORTED_SIZE_LEGACY: usize = 1 + 4 + 64;
const ENCRYPTION_DATA_FORMAT_LEGACY: u8 = 0;

// Next-gen key format.
// - Exports a 32-byte data encryption key directly, encrypted by the master
//   key.
// - Encoded with data format = 1.
pub const KEY_TYPE_AES_256_CTR: u8 = 2;
const KEY_EXPORTED_SIZE: usize = 1 + 32;
const ENCRYPTION_DATA_FORMAT: u8 = 1;

// Next-gen key type that suggests no encryption is used.
pub const KEY_TYPE_UNENCRYPTED: u8 = 3;

const MASTER_KEY_RETRY_BACKOFF_INITIAL: Duration = Duration::from_secs(1);
const MASTER_KEY_RETRY_BACKOFF_MAX: Duration = Duration::from_secs(60);

pub type Result<T> = std::result::Result<T, EncryptionKeyError>;
type KeyspaceRetryChecker = dyn Fn(u32) -> KeyspaceRetryState + Send + Sync;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyspaceRetryState {
    Unknown,
    Active,
    Inactive,
}

#[derive(Debug, Error)]
pub enum EncryptionKeyError {
    #[error("Invalid exported key type {0}")]
    InvalidKeyType(u8),

    #[error("Invalid exported key length {key_len} for type {key_type}")]
    InvalidKeyLength { key_len: usize, key_type: u8 },

    #[error("Invalid encryption meta: {0}")]
    InvalidEncryptionMeta(String),

    #[error("Requested data key {0} missing in keyspace {1}")]
    DataKeyMissing(u32, u32),

    #[error("No data key found for shard {0}")]
    NoDataKeyForShard(u64),

    #[error("Encryption info unknown for keyspace {0}")]
    EncryptionInfoUnknownForKeyspace(u32),

    #[error("Unsupported encryption data format {0}")]
    UnsupportedEncryptionDataFormat(u8),

    #[error("Unsupported KMS vendor: {0}")]
    UnsupportedVendor(String),

    #[error("Master key unavailable: {0}")]
    MasterKeyUnavailable(String),

    #[error("Crypto error: {0}")]
    Crypto(String),

    #[error(transparent)]
    Cloud(#[from] cloud::Error),
}

#[derive(Clone, Default, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct KeyspaceEncryptionConfig {
    pub enabled: bool,
    pub cmek_id: Option<String>,
    pub vendor: Option<String>,
    pub region: Option<String>,
    pub endpoint: Option<String>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub encryption_context: BTreeMap<String, String>,
}

impl KeyspaceEncryptionConfig {
    /// KMS encryption context is provided to cloud KMS APIs as a map, but our
    /// control-plane wiring often represents it as a JSON object string.
    ///
    /// For operational safety, we cap the total JSON string length.
    pub const MAX_ENCRYPTION_CONTEXT_JSON_LEN: usize = 8192;

    pub fn validate_encryption_context(
        encryption_context: &BTreeMap<String, String>,
    ) -> std::result::Result<(), String> {
        if encryption_context.is_empty() {
            return Ok(());
        }

        let json = serde_json::to_string(encryption_context)
            .map_err(|err| format!("failed to serialize encryption_context as JSON: {}", err))?;
        if json.len() > Self::MAX_ENCRYPTION_CONTEXT_JSON_LEN {
            return Err(format!(
                "encryption_context JSON length must be <= {} chars, got {}",
                Self::MAX_ENCRYPTION_CONTEXT_JSON_LEN,
                json.len()
            ));
        }
        Ok(())
    }

    /// Builds an enabled keyspace encryption config with the provided KMS
    /// fields.
    pub fn enabled(
        cmek_id: Option<String>,
        vendor: Option<String>,
        region: Option<String>,
        endpoint: Option<String>,
        encryption_context: BTreeMap<String, String>,
    ) -> Self {
        Self {
            enabled: true,
            cmek_id,
            vendor,
            region,
            endpoint,
            encryption_context,
        }
    }

    /// Parses the JSON payload stored in PD keyspace config under the
    /// `encryption` key.
    pub fn from_pd_config_value(value: &str) -> serde_json::Result<Self> {
        use serde::de::Error as _;

        let config: Self = serde_json::from_str(value)?;
        Self::validate_encryption_context(&config.encryption_context)
            .map_err(serde_json::Error::custom)?;
        Ok(config)
    }

    /// Serializes the config into the JSON payload stored in PD keyspace config
    /// under the `encryption` key.
    pub fn to_pd_config_value(&self) -> serde_json::Result<String> {
        use serde::ser::Error as _;

        Self::validate_encryption_context(&self.encryption_context)
            .map_err(serde_json::Error::custom)?;
        serde_json::to_string(self)
    }
}
#[derive(Clone)]
pub struct EncryptionKey {
    pub core: Arc<EncryptionKeyCore>,
}

impl std::fmt::Debug for EncryptionKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("encryption_key")
            .field(
                "export",
                &self.export().iter().fold(String::new(), |mut acc, byte| {
                    acc.push_str(format!("{:02X}", byte).as_str());
                    acc
                }),
            )
            .finish()
    }
}

impl EncryptionKey {
    pub fn new(cipher_text: Vec<u8>, plain_text: Vec<u8>, key_type: u8) -> Self {
        let plain_text = match key_type {
            KEY_TYPE_AES_256_CTR_LEGACY => {
                EncryptionKeyCore::transform_legacy_encryption_key(&plain_text)
            }
            KEY_TYPE_AES_256_CTR => plain_text,
            _ => unimplemented!(),
        };

        let key_id = key_id_hash_24bits(cipher_text.as_ref());
        Self {
            core: Arc::new(EncryptionKeyCore {
                keyspace_id: None,
                key_id,
                key_type,
                cipher_text,
                plain_text,
                key_manager: None,
            }),
        }
    }

    pub fn new_unencrypted_key() -> Self {
        Self {
            core: Arc::new(EncryptionKeyCore {
                keyspace_id: None,
                key_id: [0; 3],
                key_type: KEY_TYPE_UNENCRYPTED,
                cipher_text: vec![],
                plain_text: vec![],
                key_manager: None,
            }),
        }
    }

    fn new_placeholder(cipher_text: Vec<u8>, key_type: u8) -> Self {
        // Placeholder keys signal "encryption is enabled, but the plaintext key
        // material is currently unavailable" (e.g. due to KMS outage).
        //
        // This must never be treated as unencrypted; callers should fail-closed.
        let key_id = key_id_hash_24bits(cipher_text.as_ref());
        Self {
            core: Arc::new(EncryptionKeyCore {
                keyspace_id: None,
                key_id,
                key_type,
                cipher_text,
                plain_text: vec![],
                key_manager: None,
            }),
        }
    }

    pub fn with_keyspace_id(&self, keyspace_id: u32) -> Self {
        EncryptionKey {
            core: Arc::new(self.core.with_keyspace_id(keyspace_id)),
        }
    }

    pub fn with_key_manager(&self, m: Arc<EncryptionKeyManager>) -> Self {
        EncryptionKey {
            core: Arc::new(self.core.with_key_manager(m)),
        }
    }

    /// Ensures this key has usable plaintext key material.
    ///
    /// Placeholder keys (created when the master key cannot be decrypted) are
    /// refreshed from the key manager before use.
    pub fn ensure_ready(&self) -> Result<Self> {
        if self.is_ready() {
            return Ok(self.clone());
        }
        self.switch_if_header_mismatch(self.encryption_header())
    }

    // Returns the encryption key that matches the given encryption header.
    // Fetch from the key manager if necessary.
    pub fn switch_if_header_mismatch(&self, encryption_header: u32) -> Result<Self> {
        // Even if the header matches, a placeholder key must be refreshed from the
        // manager before use.
        if self.encryption_header() == encryption_header && self.is_ready() {
            return Ok(self.clone());
        }

        ENCRYPTION_KEY_SWITCH_COUNTER.inc();

        let keyspace_id = self.keyspace_id.ok_or_else(|| {
            EncryptionKeyError::InvalidEncryptionMeta("keyspace id should be set".to_owned())
        })?;
        let m = self.key_manager.clone().ok_or_else(|| {
            EncryptionKeyError::InvalidEncryptionMeta("key manager should be set".to_owned())
        })?;
        let key = m.get_data_key_by_header(keyspace_id, encryption_header)?;
        if key.encryption_header() != encryption_header {
            return Err(EncryptionKeyError::InvalidEncryptionMeta(format!(
                "encryption header mismatch: expected {}, got {}",
                encryption_header,
                key.encryption_header()
            )));
        }
        if !key.is_ready() {
            return Err(EncryptionKeyError::MasterKeyUnavailable(format!(
                "data key is not ready, keyspace_id={}, data_key_id={}",
                keyspace_id,
                key.get_key_id()
            )));
        }
        Ok(key.with_key_manager(m))
    }
}

// Computes a non-cryptographic, 3-byte hash from the ciphertext of an
// encryption key, used solely as its ID.
fn key_id_hash_24bits(data: &[u8]) -> [u8; 3] {
    let mut hasher = FxHasher::default();
    hasher.write(data);
    let h = hasher.finish();
    let truncated = (h & 0x00FF_FFFF) as u32;
    [
        ((truncated >> 16) & 0xFF) as u8,
        ((truncated >> 8) & 0xFF) as u8,
        (truncated & 0xFF) as u8,
    ]
}

impl Deref for EncryptionKey {
    type Target = EncryptionKeyCore;
    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

pub struct EncryptionKeyCore {
    pub key_type: u8,
    pub key_id: [u8; 3], // three-bytes id
    pub keyspace_id: Option<u32>,
    pub cipher_text: Vec<u8>,
    pub plain_text: Vec<u8>,
    pub key_manager: Option<Arc<EncryptionKeyManager>>,
}

impl EncryptionKeyCore {
    pub fn encrypt(&self, data: &[u8], iv_high: u64, iv_low: u32, buf: &mut Vec<u8>) {
        if self.key_type == KEY_TYPE_UNENCRYPTED {
            buf.extend_from_slice(data);
            return;
        }
        let mut iv = [0u8; 16];
        iv[0..8].copy_from_slice(&iv_high.to_be_bytes());
        iv[8..12].copy_from_slice(&iv_low.to_be_bytes());
        let cipher = Cipher::aes_256_ctr();
        let mut crypter = Crypter::new(cipher, Mode::Encrypt, &self.plain_text, Some(&iv)).unwrap();
        let origin_len = buf.len();
        let additional_len = data.len() + cipher.block_size();
        buf.resize(origin_len + additional_len, 0);
        let dst = &mut buf[origin_len..];
        let count = crypter.update(data, dst).unwrap();
        let rest = crypter.finalize(&mut dst[count..]).unwrap();
        buf.truncate(origin_len + count + rest);
    }

    pub fn decrypt(&self, ciphertext: &[u8], iv_high: u64, iv_low: u32, buf: &mut Vec<u8>) {
        if self.key_type == KEY_TYPE_UNENCRYPTED {
            buf.extend_from_slice(ciphertext);
            return;
        }
        let mut iv = [0u8; 16];
        iv[0..8].copy_from_slice(&iv_high.to_be_bytes());
        iv[8..12].copy_from_slice(&iv_low.to_be_bytes());
        let cipher = Cipher::aes_256_ctr();
        let mut crypter = Crypter::new(cipher, Mode::Decrypt, &self.plain_text, Some(&iv)).unwrap();
        let origin_len = buf.len();
        let additional_len = ciphertext.len() + cipher.block_size();
        buf.resize(origin_len + additional_len, 0);
        let dst = &mut buf[origin_len..];
        let count = crypter.update(ciphertext, dst).unwrap();
        let rest = crypter.finalize(&mut dst[count..]).unwrap();
        buf.truncate(origin_len + count + rest);
    }

    pub fn export(&self) -> Vec<u8> {
        match self.key_type {
            KEY_TYPE_AES_256_CTR_LEGACY => {
                let mut data = Vec::with_capacity(KEY_EXPORTED_SIZE_LEGACY);
                let current_ver: u32 = 0;
                data.push(KEY_TYPE_AES_256_CTR_LEGACY);
                data.extend_from_slice(&current_ver.to_be_bytes());
                data.extend_from_slice(&self.cipher_text);
                data
            }
            KEY_TYPE_AES_256_CTR => {
                let mut data = Vec::with_capacity(KEY_EXPORTED_SIZE);
                data.push(KEY_TYPE_AES_256_CTR);
                data.extend_from_slice(&self.cipher_text);
                data
            }
            KEY_TYPE_UNENCRYPTED => vec![KEY_TYPE_UNENCRYPTED],
            _ => unreachable!(),
        }
    }

    /// Returns true if this key performs no encryption and passes data
    /// through unchanged.
    pub fn is_noop(&self) -> bool {
        self.key_type == KEY_TYPE_UNENCRYPTED
    }

    /// Returns true if this key has usable plaintext key material.
    ///
    /// Placeholder keys (created when the master key cannot be decrypted)
    /// return false so callers can fail-closed.
    pub fn is_ready(&self) -> bool {
        self.is_noop() || !self.plain_text.is_empty()
    }

    // Transforms a legacy 64-byte encryption key into a 32-byte data key using
    // HMAC-SHA256 with a fixed version.
    //
    // V1 always uses version 0 since key rotation was not supported.
    fn transform_legacy_encryption_key(plain_text: &[u8]) -> Vec<u8> {
        let key_version: u32 = 0;
        let mut hmac = Hmac256::new_varkey(plain_text).unwrap();
        hmac.update(&key_version.to_be_bytes());
        hmac.finalize().into_bytes().to_vec()
    }

    pub fn get_key_id(&self) -> u32 {
        (self.key_id[0] as u32) << 16 | (self.key_id[1] as u32) << 8 | (self.key_id[2] as u32)
    }

    pub fn get_type(&self) -> u8 {
        self.key_type
    }

    pub fn with_keyspace_id(&self, keyspace_id: u32) -> Self {
        Self {
            key_type: self.key_type,
            key_id: self.key_id,
            keyspace_id: Some(keyspace_id),
            cipher_text: self.cipher_text.clone(),
            plain_text: self.plain_text.clone(),
            key_manager: self.key_manager.clone(),
        }
    }

    pub fn with_key_manager(&self, key_manager: Arc<EncryptionKeyManager>) -> Self {
        Self {
            key_type: self.key_type,
            key_id: self.key_id,
            keyspace_id: self.keyspace_id,
            cipher_text: self.cipher_text.clone(),
            plain_text: self.plain_text.clone(),
            key_manager: Some(key_manager),
        }
    }

    /// Returns the 4-byte encryption header that identifies the data key within
    /// the keyspace. The first byte is the data format version; the remaining 3
    /// bytes encode the data key ID.
    ///
    /// This header is written alongside the encrypted data and is required
    /// later to locate and use the correct data key during decryption.
    pub fn encryption_header(&self) -> u32 {
        match self.key_type {
            KEY_TYPE_AES_256_CTR_LEGACY => ENCRYPTION_DATA_FORMAT_LEGACY as u32,
            KEY_TYPE_AES_256_CTR => ((ENCRYPTION_DATA_FORMAT as u32) << 24) | self.get_key_id(),
            KEY_TYPE_UNENCRYPTED => 0,
            _ => unreachable!(),
        }
    }

    pub fn encryption_block_size(&self) -> usize {
        Cipher::aes_256_ctr().block_size()
    }
}

impl Drop for EncryptionKeyCore {
    fn drop(&mut self) {
        // Zeroize sensitive fields.
        self.plain_text.zeroize();
    }
}

#[derive(Debug, EnumString, Display, PartialEq)]
#[strum(serialize_all = "kebab_case", ascii_case_insensitive)]
pub enum KmsVendor {
    Aws,
    Aliyun,
    Test,
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug, Default)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct MasterKeyConfig {
    // Encrypted master key, base64 encoded.
    pub cipher_text: String,
    // KMS info
    pub key_id: String,
    pub region: String,
    pub vendor: String,
    pub endpoint: String,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub encryption_context: BTreeMap<String, String>,
}

impl MasterKeyConfig {
    pub fn override_from_env(&mut self) {
        Self::env_or_default("CSE_MASTER_KEY_ID", &mut self.key_id);
        Self::env_or_default("CSE_MASTER_KEY_CIPHER_TEXT", &mut self.cipher_text);
        Self::env_or_default("CSE_MASTER_KEY_VENDOR", &mut self.vendor);
        Self::env_or_default("AWS_REGION", &mut self.region);
    }

    fn env_or_default(name: &str, val: &mut String) {
        if let Ok(v) = std::env::var(name) {
            *val = v;
        }
    }

    fn cloud_kms_config(&self) -> cloud::Result<cloud::kms::Config> {
        cloud::kms::Config::from_parts(
            self.key_id.clone(),
            self.region.clone(),
            self.endpoint.clone(),
            self.vendor.clone(),
            self.encryption_context.clone(),
        )
    }

    /// Generates a new master key and its encrypted form using the configured
    /// KMS vendor.
    pub async fn generate_new_master_key(&self) -> Result<(MasterKey, cloud::EncryptedKey)> {
        let start = Instant::now_coarse();
        defer! {
            MASTER_KEY_OPS_DURATION.generate.observe(start.saturating_elapsed().as_secs_f64())
        };
        let vendor = self.vendor.parse::<KmsVendor>();
        let result = match vendor {
            Ok(KmsVendor::Aws) => {
                let kms = aws::AwsKms::new(self.cloud_kms_config()?)?;
                let key_pair = kms.generate_data_key().await?;

                let master_key = MasterKey::new(key_pair.plaintext.as_slice());
                let master_key_ciphertext =
                    cloud::EncryptedKey::new(key_pair.encrypted.into_inner())?;
                Ok((master_key, master_key_ciphertext))
            }
            Ok(KmsVendor::Aliyun) => {
                let key_pair =
                    aliyun::generate_data_key(&self.key_id, &self.region, &self.encryption_context)
                        .await
                        .map_err(|e| cloud::Error::KmsError(KmsError::Other(Box::new(e))))?;
                let master_key = MasterKey::new(key_pair.plaintext.as_slice());
                let master_key_ciphertext =
                    cloud::EncryptedKey::new(key_pair.encrypted.into_inner())?;
                Ok((master_key, master_key_ciphertext))
            }
            Ok(KmsVendor::Test) => {
                let mut master_key = self.key_id.as_bytes().to_vec();
                master_key.resize(32, 11);
                let master_key_ciphertext = cloud::EncryptedKey::new(master_key.clone())?; // no encryption
                Ok((MasterKey::new(&master_key), master_key_ciphertext))
            }
            _ => Err(EncryptionKeyError::UnsupportedVendor(self.vendor.clone())),
        };
        if let Err(err) = &result {
            observe_master_key_failure("generate", &self.key_id, &self.vendor, err);
        }
        result
    }

    /// Rewraps an existing master key plaintext using the configured KMS
    /// vendor.
    pub async fn rewrap_master_key(&self, plain_text: &[u8]) -> Result<cloud::EncryptedKey> {
        let start = Instant::now_coarse();
        defer! {
            MASTER_KEY_OPS_DURATION.generate.observe(start.saturating_elapsed().as_secs_f64())
        };
        let vendor = self.vendor.parse::<KmsVendor>();
        match vendor {
            Ok(KmsVendor::Aws) => {
                let kms = aws::AwsKms::new(self.cloud_kms_config()?)?;
                kms.encrypt_data_key(plain_text).await.map_err(Into::into)
            }
            Ok(KmsVendor::Aliyun) => {
                // TODO: support Aliyun master key encryption.
                Err(EncryptionKeyError::UnsupportedVendor(self.vendor.clone()))
            }
            Ok(KmsVendor::Test) => {
                cloud::EncryptedKey::new(plain_text.to_vec()).map_err(Into::into)
            }
            _ => Err(EncryptionKeyError::UnsupportedVendor(self.vendor.clone())),
        }
    }

    /// Decrypts the encrypted master key using the configured KMS vendor.
    pub async fn decrypt(&self, is_legacy: bool) -> Result<MasterKey> {
        let start = Instant::now_coarse();
        defer!({
            if !is_legacy {
                let elapsed = start.saturating_elapsed().as_secs_f64();
                info!(
                    "[CMEK] decrypt master key took {}s, cmek_id={}, vendor={}",
                    elapsed, self.key_id, self.vendor
                );
                MASTER_KEY_OPS_DURATION.decrypt.observe(elapsed);
            }
        });

        let vendor = self.vendor.parse::<KmsVendor>();
        let result = match vendor {
            Ok(KmsVendor::Aws) => {
                let aws_kms = aws::AwsKms::new(self.cloud_kms_config()?)?;
                let encrypted_key =
                    cloud::EncryptedKey::new(base64::decode(&self.cipher_text).unwrap()).unwrap();
                let master_key_plain_text = aws_kms.decrypt_data_key(&encrypted_key).await?;
                Ok(MasterKey::new(&master_key_plain_text))
            }
            Ok(KmsVendor::Aliyun) => {
                let master_key_plain_text = aliyun::decrypt_master_key(
                    &self.cipher_text,
                    &self.region,
                    &self.encryption_context,
                )
                .await
                .map_err(|e| cloud::Error::KmsError(KmsError::Other(Box::new(e))))?;
                Ok(MasterKey::new(&master_key_plain_text))
            }
            Ok(KmsVendor::Test) => {
                let mut master_key = if self.cipher_text.is_empty() {
                    self.key_id.as_bytes().to_vec()
                } else {
                    base64::decode(&self.cipher_text).unwrap()
                };
                master_key.resize(32, 11);
                Ok(MasterKey::new(&master_key))
            }
            _ => {
                if is_legacy {
                    // use a fixed master key for test.
                    let master_key = vec![1u8; 32];
                    Ok(MasterKey::new(&master_key))
                } else {
                    // For next-gen, reject unknown vendors.
                    Err(EncryptionKeyError::UnsupportedVendor(self.vendor.clone()))
                }
            }
        };
        if let Err(err) = &result {
            observe_master_key_failure("decrypt", &self.key_id, &self.vendor, err);
        }
        result
    }
}

pub fn master_key_encryption_context(
    master_key: &kvenginepb::MasterKey,
) -> BTreeMap<String, String> {
    master_key
        .get_encryption_context()
        .iter()
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect()
}

pub fn set_master_key_encryption_context(
    master_key: &mut kvenginepb::MasterKey,
    encryption_context: &BTreeMap<String, String>,
) {
    master_key.set_encryption_context(
        encryption_context
            .iter()
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect(),
    );
}

fn observe_master_key_failure(
    operation: &'static str,
    cmek_id: &str,
    vendor: &str,
    err: &EncryptionKeyError,
) {
    MASTER_KEY_FAILURE_COUNT
        .with_label_values(&[operation])
        .inc();
    warn!(
        "[CMEK] master key operation failed";
        "type" => operation,
        "cmek_id" => cmek_id,
        "vendor" => vendor,
        "err" => %err,
    );
}

#[derive(Clone)]
pub struct MasterKey {
    core: Arc<MasterKeyCore>,
}

impl MasterKey {
    pub fn new(plain_text: &[u8]) -> Self {
        Self {
            core: Arc::new(MasterKeyCore {
                master_key: plain_text.to_vec(),
            }),
        }
    }
}

impl Deref for MasterKey {
    type Target = MasterKeyCore;

    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

// ExportedMasterKey is a dedicated type for exported master key,
// which is used to avoid accidentally printing the master key.
#[derive(Deref, PartialEq)]
pub struct ExportedMasterKey(Vec<u8>);

impl ExportedMasterKey {
    pub fn new(master_key: Vec<u8>) -> Self {
        Self(master_key)
    }
}

impl std::fmt::Debug for ExportedMasterKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("ExportedMasterKey")
            .field(&"REDACTED".to_string())
            .finish()
    }
}

pub struct MasterKeyCore {
    master_key: Vec<u8>,
}

fn parse_exported_encryption_key(mut exported: &[u8]) -> Result<(u8, Vec<u8>)> {
    let key_len = exported.len();
    let key_type = exported.get_u8();
    let expected_len = match key_type {
        KEY_TYPE_AES_256_CTR_LEGACY => KEY_EXPORTED_SIZE_LEGACY,
        KEY_TYPE_AES_256_CTR => KEY_EXPORTED_SIZE,
        KEY_TYPE_UNENCRYPTED => 1,
        _ => return Err(EncryptionKeyError::InvalidKeyType(key_type)),
    };
    if expected_len != key_len {
        return Err(EncryptionKeyError::InvalidKeyLength { key_len, key_type });
    }

    if key_type == KEY_TYPE_UNENCRYPTED {
        return Ok((key_type, vec![]));
    }

    if key_type == KEY_TYPE_AES_256_CTR_LEGACY {
        let key_ver = exported.get_u32();
        if key_ver != 0 {
            return Err(EncryptionKeyError::InvalidEncryptionMeta(format!(
                "unexpected legacy encryption key version {key_ver}"
            )));
        }
    }

    Ok((key_type, exported.to_vec()))
}

fn placeholder_data_key_from_encryption_meta(
    meta: &EncryptionMeta,
    data_key_id: u32,
    keyspace_id: u32,
) -> Result<EncryptionKey> {
    let data_key = meta
        .data_keys
        .get(&data_key_id)
        .ok_or_else(|| EncryptionKeyError::DataKeyMissing(data_key_id, keyspace_id))?;
    let (key_type, cipher_text) = parse_exported_encryption_key(&data_key.ciphertext)?;
    match key_type {
        KEY_TYPE_UNENCRYPTED => {
            Ok(EncryptionKey::new_unencrypted_key().with_keyspace_id(keyspace_id))
        }
        KEY_TYPE_AES_256_CTR => {
            Ok(EncryptionKey::new_placeholder(cipher_text, key_type).with_keyspace_id(keyspace_id))
        }
        KEY_TYPE_AES_256_CTR_LEGACY => Err(EncryptionKeyError::UnsupportedEncryptionDataFormat(
            ENCRYPTION_DATA_FORMAT_LEGACY,
        )),
        _ => Err(EncryptionKeyError::InvalidKeyType(key_type)),
    }
}

impl MasterKeyCore {
    pub fn generate_encryption_key(&self) -> EncryptionKey {
        let mut rng = rand::thread_rng();
        let mut plain_text = vec![0u8; 32];
        rng.fill_bytes(&mut plain_text[..]);
        let cipher_text =
            symm::encrypt(Cipher::aes_256_ctr(), &self.master_key, None, &plain_text).unwrap();
        EncryptionKey::new(cipher_text, plain_text, KEY_TYPE_AES_256_CTR)
    }

    pub fn decrypt_encryption_key(&self, exported: &[u8]) -> Result<EncryptionKey> {
        let (key_type, cipher_text) = parse_exported_encryption_key(exported)?;
        if key_type == KEY_TYPE_UNENCRYPTED {
            return Ok(EncryptionKey::new_unencrypted_key());
        }
        let plain_text = symm::decrypt(Cipher::aes_256_ctr(), &self.master_key, None, &cipher_text)
            .map_err(|e| EncryptionKeyError::Crypto(e.to_string()))?;
        Ok(EncryptionKey::new(cipher_text, plain_text, key_type))
    }

    pub fn export(&self) -> ExportedMasterKey {
        ExportedMasterKey::new(self.master_key.clone())
    }
}

impl Drop for MasterKeyCore {
    fn drop(&mut self) {
        // Zeroize sensitive fields.
        self.master_key.zeroize();
    }
}

use protobuf::Message;
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct EncryptionKeyRef {
    keyspace_id: u32,
    data_key_id: u32,
    unencrypted: bool,
}

/// Extracts the current data key from serialized `EncryptionMeta` bytes.
///
/// This is typically used on the write path to ensure the correct data key is
/// used for encryption. Internally registers the `EncryptionMeta` if needed and
/// returns the active data key associated with it.
pub fn current_data_key_from_encryption_meta_bytes(
    m: Arc<EncryptionKeyManager>,
    encryption_meta_bytes: &[u8],
    keyspace_id: Option<u32>,
) -> Result<EncryptionKey> {
    let key = m.register_encryption_meta_if_needed(encryption_meta_bytes, keyspace_id);
    key.map(|k| k.with_key_manager(m))
}

/// A singleton that manages encryption keys across all keyspaces.
pub struct EncryptionKeyManager {
    // Tokio runtime for handling KMS operations (master key decryption).
    runtime: Arc<AsyncSafeRuntime>,

    // shard_id -> (keyspace_id, data_key_id)
    shard_to_current_key: DashMap<u64, EncryptionKeyRef>,

    // keyspace_id -> keyspace encryption entry
    keyspace_to_encryption_entry: DashMap<u32, Arc<KeyspaceEncryptionEntry>>,

    // Keyspaces that are known to have no encryption.
    unencrypted_keyspaces: DashSet<u32>,

    // Reports whether retrying a keyspace-scoped encryption key is still
    // meaningful. This is used to stop background retry loops for tombstoned
    // keyspaces without coupling the manager to PD directly.
    keyspace_retry_checker: Arc<RwLock<Option<Arc<KeyspaceRetryChecker>>>>,
}

impl Default for EncryptionKeyManager {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for EncryptionKeyManager {
    fn drop(&mut self) {
        // Release cached keyspace entries before the owning runtime field is
        // dropped, so the runtime can usually become uniquely owned and enter
        // its shutdown path immediately when the manager is torn down.
        self.keyspace_to_encryption_entry.clear();
        self.shard_to_current_key.clear();
        self.unencrypted_keyspaces.clear();
    }
}

impl EncryptionKeyManager {
    pub fn new() -> Self {
        let runtime = Arc::new(AsyncSafeRuntime::new(
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .thread_name("encryption-manager")
                .enable_all()
                .build()
                .unwrap(),
        ));

        Self {
            runtime,
            shard_to_current_key: DashMap::new(),
            keyspace_to_encryption_entry: DashMap::new(),
            unencrypted_keyspaces: DashSet::new(),
            keyspace_retry_checker: Arc::new(RwLock::new(None)),
        }
    }

    pub fn set_keyspace_retry_checker(&self, checker: Arc<KeyspaceRetryChecker>) {
        *self
            .keyspace_retry_checker
            .write()
            .expect("RwLock on keyspace retry checker is poisoned") = Some(checker);
    }

    /// Registers the given `EncryptionMeta` if needed and returns the current
    /// data key from that exact incoming metadata.
    fn register_encryption_meta_if_needed(
        &self,
        encryption_meta_bytes: &[u8],
        keyspace_id: Option<u32>,
    ) -> Result<EncryptionKey> {
        let mut incoming = kvenginepb::EncryptionMeta::default();
        incoming
            .merge_from_bytes(encryption_meta_bytes)
            .map_err(|e| {
                EncryptionKeyError::InvalidEncryptionMeta(format!(
                    "failed to parse encryption meta: {}",
                    e
                ))
            })?;
        let incoming_keyspace_id = incoming.get_keyspace_id();

        let target_keyspace_id = keyspace_id
            .filter(|keyspace_id| *keyspace_id > 0)
            .unwrap_or_else(|| incoming.get_keyspace_id());

        if target_keyspace_id != incoming_keyspace_id {
            warn!(
                "[CMEK] incoming encryption meta has a mismatched keyspace id; use target keyspace id as source of truth";
                "target_keyspace_id" => target_keyspace_id,
                "incoming_keyspace_id" => incoming_keyspace_id,
            );
        }
        self.unencrypted_keyspaces.remove(&target_keyspace_id);

        let entry = self
            .keyspace_to_encryption_entry
            .entry(target_keyspace_id)
            .or_insert_with(|| {
                Arc::new(KeyspaceEncryptionEntry::new(
                    target_keyspace_id,
                    &incoming,
                    self.runtime.clone(),
                    self.keyspace_retry_checker.clone(),
                ))
            })
            .clone();
        entry.update_cached_meta_if_preferred(&incoming);

        // Always resolve the returned key from the incoming meta itself. The
        // cached keyspace-level meta is only a best-effort view and may stay on
        // a different meta than the exact incoming one.
        let current_data_key_id = incoming.get_current().data_key_id;
        match entry.resolve_data_key_from_meta(&incoming, current_data_key_id) {
            Ok(data_key) => Ok(data_key),
            Err(err) => match err {
                EncryptionKeyError::Cloud(_) | EncryptionKeyError::MasterKeyUnavailable(_) => {
                    warn!(
                        "[CMEK] master key unavailable; return placeholder data key";
                        "keyspace_id" => target_keyspace_id,
                        "data_key_id" => current_data_key_id,
                        "err" => %err,
                    );
                    placeholder_data_key_from_encryption_meta(
                        &incoming,
                        current_data_key_id,
                        target_keyspace_id,
                    )
                }
                _ => Err(err),
            },
        }
    }

    /// Registers the current encryption key used by a shard (region).
    pub fn register_current_key_for_shard(&self, shard_id: u64, k: EncryptionKey) {
        if k.get_type() == KEY_TYPE_AES_256_CTR_LEGACY {
            // We don't expect the EncryptionKeyManager to deal with
            // legacy keys.
            return;
        }
        assert!(k.keyspace_id.is_some());
        let keyspace_id = k.keyspace_id.unwrap();
        let key_ref = EncryptionKeyRef {
            keyspace_id,
            data_key_id: k.get_key_id(),
            unencrypted: k.get_type() == KEY_TYPE_UNENCRYPTED,
        };
        self.shard_to_current_key.insert(shard_id, key_ref);
        self.update_encryption_stats();
    }

    /// Returns the current encryption key for the given shard, if available.
    ///
    /// Might be used by TiFlash FFI.
    pub fn current_key_by_shard(&self, shard_id: u64) -> Result<EncryptionKey> {
        let key_ref = self
            .shard_to_current_key
            .get(&shard_id)
            .ok_or_else(|| EncryptionKeyError::NoDataKeyForShard(shard_id))?;
        if key_ref.unencrypted {
            return Ok(EncryptionKey::new_unencrypted_key().with_keyspace_id(key_ref.keyspace_id));
        }
        let entry = self
            .keyspace_to_encryption_entry
            .get(&key_ref.keyspace_id)
            .unwrap();
        entry.get_data_key(key_ref.data_key_id)
    }

    pub fn encryption_meta_by_keyspace(&self, keyspace_id: u32) -> Option<Arc<EncryptionMeta>> {
        self.keyspace_to_encryption_entry
            .get(&keyspace_id)
            .map(|entry| entry.value().encryption_meta())
    }

    /// Deregisters the encryption key associated with a shard.
    pub fn deregister_current_key_for_shard(&self, shard_id: u64) {
        self.shard_to_current_key.remove(&shard_id);
        self.update_encryption_stats();
    }

    fn update_encryption_stats(&self) {
        ENCRYPTION_REGION_COUNT_GAUGE.set(self.shard_to_current_key.len() as i64);
        let keyspace_count = self
            .shard_to_current_key
            .iter()
            .map(|entry| entry.value().keyspace_id)
            .collect::<std::collections::HashSet<_>>()
            .len();
        ENCRYPTION_KEYSPACE_ACTIVE_COUNT_GAUGE.set(keyspace_count as i64);
        ENCRYPTION_KEYSPACE_REGISTERED_COUNT_GAUGE
            .set(self.keyspace_to_encryption_entry.len() as i64);
    }

    /// Returns the current encryption key for the given keyspace, if available.
    pub fn current_key_by_keyspace(&self, keyspace_id: u32) -> Result<Option<EncryptionKey>> {
        if self.unencrypted_keyspaces.contains(&keyspace_id) {
            return Ok(None);
        }

        if let Some(entry) = self.keyspace_to_encryption_entry.get(&keyspace_id) {
            let data_key_id = entry.current_data_key_id();
            let data_key = entry.get_data_key(data_key_id)?;
            return Ok(Some(data_key));
        }

        Err(EncryptionKeyError::EncryptionInfoUnknownForKeyspace(
            keyspace_id,
        ))
    }

    /// Marks a keyspace as unencrypted.
    pub fn mark_keyspace_as_unencrypted(&self, keyspace_id: u32) {
        self.unencrypted_keyspaces.insert(keyspace_id);
    }

    /// Returns the master key from the given `EncryptionMeta`.
    /// If the keyspace has not been registered yet, it will be registered
    /// first.
    pub fn get_or_decrypt_master_key(&self, m: &EncryptionMeta) -> Result<Arc<MasterKey>> {
        let entry = self
            .keyspace_to_encryption_entry
            .entry(m.keyspace_id)
            .or_insert_with(|| {
                Arc::new(KeyspaceEncryptionEntry::new(
                    m.keyspace_id,
                    m,
                    self.runtime.clone(),
                    self.keyspace_retry_checker.clone(),
                ))
            })
            .clone();
        entry.decrypt_master_key(m)
    }

    /// Returns a reference to the internal runtime used for KMS operations.
    pub fn get_runtime(&self) -> &tokio::runtime::Runtime {
        self.runtime.as_ref()
    }

    /// Retrieves the data key for a given keyspace and encryption header.
    fn get_data_key_by_header(
        &self,
        keyspace_id: u32,
        encryption_header: u32,
    ) -> Result<EncryptionKey> {
        if encryption_header == 0 {
            return Ok(EncryptionKey::new_unencrypted_key().with_keyspace_id(keyspace_id));
        }
        let encryption_format = (encryption_header >> 24) as u8;
        match encryption_format {
            ENCRYPTION_DATA_FORMAT_LEGACY => Err(
                EncryptionKeyError::UnsupportedEncryptionDataFormat(encryption_format),
            ),
            ENCRYPTION_DATA_FORMAT => {
                let data_key_id = encryption_header & 0x00FF_FFFF;
                let entry = self
                    .keyspace_to_encryption_entry
                    .get(&keyspace_id)
                    .ok_or_else(|| {
                        EncryptionKeyError::EncryptionInfoUnknownForKeyspace(keyspace_id)
                    })?;
                entry.get_data_key(data_key_id)
            }
            other => Err(EncryptionKeyError::UnsupportedEncryptionDataFormat(other)),
        }
    }
}

/// Holds all encryption-related info for a single keyspace.
///
/// It handles the caching and lookup of encryption metadata, data keys,
/// and master keys.
#[derive(Default)]
struct MasterKeyCacheState {
    master_key: Option<Arc<MasterKey>>,
    retry_task_running: bool,
    retry_abandoned: bool,
    last_err: Option<String>,
}

struct KeyspaceEncryptionEntry {
    // The keyspace this entry is registered for. It can differ from the
    // keyspace_id inside the cached `EncryptionMeta` in restore scenarios where
    // the serialized meta is reused across clusters.
    keyspace_id: u32,

    // Tokio runtime for handling KMS operations (master key decryption).
    runtime: Arc<AsyncSafeRuntime>,
    keyspace_retry_checker: Arc<RwLock<Option<Arc<KeyspaceRetryChecker>>>>,

    // meta is read-often, updated on rotation
    meta: RwLock<Arc<EncryptionMeta>>,

    // data_key_id -> key (fast reads)
    data_key_cache: DashMap<u32, EncryptionKey>,

    // ciphertext -> decrypted master key
    master_key_cache: DashMap<Vec<u8>, Arc<Mutex<MasterKeyCacheState>>>,
}

impl KeyspaceEncryptionEntry {
    pub fn new(
        keyspace_id: u32,
        encryption_meta: &EncryptionMeta,
        rt: Arc<AsyncSafeRuntime>,
        keyspace_retry_checker: Arc<RwLock<Option<Arc<KeyspaceRetryChecker>>>>,
    ) -> Self {
        Self {
            keyspace_id,
            keyspace_retry_checker,
            meta: RwLock::new(Arc::new(encryption_meta.clone())),
            data_key_cache: DashMap::new(),
            master_key_cache: DashMap::new(),
            runtime: rt,
        }
    }

    pub fn update_cached_meta_if_preferred(&self, incoming: &kvenginepb::EncryptionMeta) {
        let mut g = self
            .meta
            .write()
            .expect("RwLock on encryption meta is poisoned");
        let cached = g.as_ref();
        let cached_file_id = cached.get_current().get_file_id();
        let incoming_file_id = incoming.get_current().get_file_id();
        let prefer_due_to_rotation =
            self.is_rotated_config(incoming) && incoming_file_id > cached_file_id;
        let prefer_due_to_restore =
            self.is_restored_config(incoming) && self.is_initial_config(cached);
        // Handle the special case where a keyspace is restored from another
        // keyspace. The target keyspace is expected to be empty, but it may
        // already have its own initial encryption config from keyspace
        // creation. That initial config must be overridden by the incoming
        // config from the source keyspace so the target keyspace can read SST
        // files encrypted by the source keyspace.
        //
        // That restored-config override is the only special case. After it
        // happens, later metas are expected to belong to the target keyspace
        // again, so matching metas should advance this cache by file id.
        if prefer_due_to_rotation || prefer_due_to_restore {
            info!(
                "[CMEK] update cached encryption meta";
                "keyspace_id" => self.keyspace_id,
                "cached_meta_file_id" => cached_file_id,
                "incoming_meta_file_id" => incoming_file_id,
                "cached_meta_keyspace_id" => cached.get_keyspace_id(),
                "incoming_keyspace_id" => incoming.get_keyspace_id(),
                "cached_data_key_count" => cached.get_data_keys().len(),
                "incoming_data_key_count" => incoming.get_data_keys().len(),
                "prefer_due_to_rotation" => prefer_due_to_rotation,
                "prefer_due_to_restore" => prefer_due_to_restore,
            );
            *g = Arc::new(incoming.clone());
        }
    }

    /// Returns true when the meta still looks like the first config created
    /// for a brand-new encrypted keyspace.
    fn is_initial_config(&self, meta: &kvenginepb::EncryptionMeta) -> bool {
        meta.get_keyspace_id() == self.keyspace_id && meta.get_data_keys().len() <= 1
    }

    /// Returns true when the meta originates from a different keyspace.
    fn is_restored_config(&self, meta: &kvenginepb::EncryptionMeta) -> bool {
        meta.get_keyspace_id() != self.keyspace_id
    }

    fn is_rotated_config(&self, meta: &kvenginepb::EncryptionMeta) -> bool {
        meta.get_keyspace_id() == self.keyspace_id && meta.get_data_keys().len() > 1
    }

    fn keyspace_retry_state(&self) -> KeyspaceRetryState {
        self.keyspace_retry_checker
            .read()
            .expect("RwLock on keyspace retry checker is poisoned")
            .as_ref()
            .map(|checker| checker(self.keyspace_id))
            .unwrap_or(KeyspaceRetryState::Unknown)
    }

    fn encryption_meta(&self) -> Arc<EncryptionMeta> {
        self.meta
            .read()
            .expect("RwLock on encryption meta is poisoned")
            .clone()
    }

    fn current_data_key_id(&self) -> u32 {
        self.meta
            .read()
            .expect("RwLock on encryption meta is poisoned")
            .get_current()
            .data_key_id
    }

    /// Retrieves or decrypts the data key from the cached keyspace metadata and
    /// caches it.
    fn get_data_key(&self, data_key_id: u32) -> Result<EncryptionKey> {
        if let Some(key) = self.data_key_cache.get(&data_key_id) {
            return Ok(key.value().clone());
        }
        let m = self
            .meta
            .read()
            .expect("RwLock on encryption meta is poisoned");
        self.resolve_data_key_from_meta(m.as_ref(), data_key_id)
    }

    /// Resolves the requested data key from the provided metadata and caches it
    /// for later lookups.
    fn resolve_data_key_from_meta(
        &self,
        m: &EncryptionMeta,
        data_key_id: u32,
    ) -> Result<EncryptionKey> {
        let start = Instant::now_coarse();
        defer!({
            ENCRYPTION_KEY_GET_DURATION.observe(start.saturating_elapsed().as_secs_f64());
        });
        let data_key = m
            .data_keys
            .get(&data_key_id)
            .ok_or_else(|| EncryptionKeyError::DataKeyMissing(data_key_id, self.keyspace_id))?;

        let master_key = self.decrypt_master_key(m)?;
        let key = master_key
            .decrypt_encryption_key(&data_key.ciphertext)?
            .with_keyspace_id(self.keyspace_id);
        self.cache_data_key(data_key_id, key.clone());
        Ok(key)
    }

    fn cache_data_key(&self, data_key_id: u32, key: EncryptionKey) {
        if let dashmap::mapref::entry::Entry::Vacant(slot) = self.data_key_cache.entry(data_key_id)
        {
            slot.insert(key);
        }
    }

    /// Decrypts the master key from the given `EncryptionMeta`.
    ///
    /// If the decrypted master key is already cached, it is returned directly.
    /// Otherwise, it is decrypted via KMS and stored for future reuse.
    pub fn decrypt_master_key(&self, m: &EncryptionMeta) -> Result<Arc<MasterKey>> {
        let master_key = m
            .master_key
            .as_ref()
            .ok_or_else(|| {
                EncryptionKeyError::InvalidEncryptionMeta(
                    "encryption meta is missing master key config".to_owned(),
                )
            })?
            .clone();
        let ciphertext = master_key.ciphertext.clone();

        // Insert a shared mutex-protected slot for this master key if it
        // doesn't exist. The mutex is for avoiding duplicate calls to KMS.
        let entry = self
            .master_key_cache
            .entry(ciphertext)
            .or_insert_with(|| Arc::new(Mutex::new(MasterKeyCacheState::default())))
            .clone();

        let mut guard = entry.lock().unwrap();
        if let Some(master_key) = &guard.master_key {
            return Ok(master_key.clone());
        }
        if guard.retry_abandoned {
            let msg = guard
                .last_err
                .clone()
                .unwrap_or_else(|| "master key retry has been abandoned".to_owned());
            return Err(EncryptionKeyError::MasterKeyUnavailable(msg));
        }
        if guard.retry_task_running {
            let msg = guard
                .last_err
                .clone()
                .unwrap_or_else(|| "master key decryption is in retry/backoff".to_owned());
            return Err(EncryptionKeyError::MasterKeyUnavailable(msg));
        }

        let master_key_config = MasterKeyConfig {
            key_id: master_key.cmek_id.clone(),
            vendor: master_key.vendor.clone(),
            region: master_key.region.clone(),
            endpoint: master_key.endpoint.clone(),
            cipher_text: base64::encode(master_key.ciphertext.clone()),
            encryption_context: master_key_encryption_context(&master_key),
        };
        let fut = master_key_config.decrypt(false /* is_legacy */);
        let res = if tokio::runtime::Handle::try_current().is_ok() {
            // Inside a Tokio runtime (e.g. in
            // `TxnChunkHandler::acquire_keyspace_info`), calling
            // `block_on` directly would stall the scheduler. Use
            // `block_in_place` instead.
            tokio::task::block_in_place(|| self.runtime.block_on(fut))
        } else {
            self.runtime.block_on(fut)
        };

        match res {
            Ok(master_key) => {
                let arc_key = Arc::new(master_key);
                guard.master_key = Some(arc_key.clone());
                guard.retry_abandoned = false;
                guard.last_err = None;
                Ok(arc_key)
            }
            Err(err) => {
                let err_str = err.to_string();
                if self.keyspace_retry_state() == KeyspaceRetryState::Inactive {
                    let give_up_msg = format!(
                        "keyspace {} is inactive in PD; stop retrying master key",
                        self.keyspace_id
                    );
                    guard.last_err = Some(give_up_msg.clone());
                    guard.retry_task_running = false;
                    guard.retry_abandoned = true;
                    return Err(EncryptionKeyError::MasterKeyUnavailable(give_up_msg));
                }
                guard.last_err = Some(err_str.clone());
                guard.retry_task_running = true;
                guard.retry_abandoned = false;
                drop(guard);

                // Retry in background with exponential backoff. Requests should
                // fail fast while retrying.
                let entry = entry.clone();
                let runtime = self.runtime.clone();
                let cfg = master_key_config.clone();
                let keyspace_id = self.keyspace_id;
                let keyspace_retry_checker = self.keyspace_retry_checker.clone();
                runtime.spawn(async move {
                    let mut backoff = MASTER_KEY_RETRY_BACKOFF_INITIAL;
                    loop {
                        tokio::time::sleep(backoff).await;
                        if keyspace_retry_checker
                            .read()
                            .expect("RwLock on keyspace retry checker is poisoned")
                            .as_ref()
                            .map(|checker| checker(keyspace_id))
                            == Some(KeyspaceRetryState::Inactive)
                        {
                            let mut guard = entry.lock().unwrap();
                            guard.retry_task_running = false;
                            guard.retry_abandoned = true;
                            guard.last_err = Some(format!(
                                "keyspace {} is inactive in PD; stop retrying master key",
                                keyspace_id
                            ));
                            return;
                        }
                        match cfg.decrypt(false /* is_legacy */).await {
                            Ok(master_key) => {
                                let mut guard = entry.lock().unwrap();
                                guard.master_key = Some(Arc::new(master_key));
                                guard.retry_task_running = false;
                                guard.retry_abandoned = false;
                                guard.last_err = None;
                                return;
                            }
                            Err(err) => {
                                let mut guard = entry.lock().unwrap();
                                guard.last_err = Some(err.to_string());
                                backoff = cmp::min(
                                    backoff.saturating_mul(2),
                                    MASTER_KEY_RETRY_BACKOFF_MAX,
                                );
                            }
                        }
                    }
                });

                Err(EncryptionKeyError::MasterKeyUnavailable(err_str))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use rand::Rng;

    use super::*;

    pub fn generate_encryption_key_v1(master_key: &MasterKey) -> EncryptionKey {
        let mut rng = rand::thread_rng();
        let mut plain_text = vec![0u8; 64];
        rng.fill_bytes(&mut plain_text[..]);
        let cipher_text = symm::encrypt(
            Cipher::aes_256_ctr(),
            &master_key.export(),
            None,
            &plain_text,
        )
        .unwrap();
        EncryptionKey::new(cipher_text, plain_text, KEY_TYPE_AES_256_CTR_LEGACY)
    }

    #[test]
    fn test_kms_vendor_parse() {
        let cases = [
            ("aws", KmsVendor::Aws),
            ("Aws", KmsVendor::Aws),
            ("AWS", KmsVendor::Aws),
            ("aliyun", KmsVendor::Aliyun),
            ("Aliyun", KmsVendor::Aliyun),
            ("test", KmsVendor::Test),
        ];

        for (input, expected) in cases {
            assert_eq!(expected, input.parse::<KmsVendor>().unwrap());
        }
    }

    #[test]
    fn test_master_key_encryption_context_round_trip() {
        let mut master_key = kvenginepb::MasterKey::default();
        let encryption_context = BTreeMap::from([
            ("ExternalId".to_owned(), "customer-42".to_owned()),
            ("tenant".to_owned(), "acme".to_owned()),
        ]);
        set_master_key_encryption_context(&mut master_key, &encryption_context);
        assert_eq!(
            master_key_encryption_context(&master_key),
            encryption_context
        );
    }

    #[test]
    fn test_encryption() {
        let master_key_plain_text = rand::thread_rng().gen::<[u8; 32]>().to_vec();
        let master_key = MasterKey::new(&master_key_plain_text);
        for encryption_key in [
            generate_encryption_key_v1(&master_key),
            master_key.generate_encryption_key(),
        ] {
            let mut encrypted = vec![];
            encryption_key.encrypt(b"hello", 123, 12, &mut encrypted);

            // Test the key export code path.
            let exported = encryption_key.export();
            let encryption_key = master_key
                .decrypt_encryption_key(&exported)
                .expect("failed to decrypt encryption key");

            let mut decrypted = vec![];
            encryption_key.decrypt(&encrypted, 123, 12, &mut decrypted);
            assert_eq!(decrypted, b"hello");
        }
    }

    fn new_test_runtime() -> Arc<tokio::runtime::Runtime> {
        Arc::new(
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap(),
        )
    }

    fn build_test_encryption_meta(keyspace_id: u32) -> (kvenginepb::EncryptionMeta, EncryptionKey) {
        let mut config = MasterKeyConfig::default();
        config.vendor = "test".to_owned();
        let (master_key, master_key_ciphertext) = new_test_runtime()
            .block_on(config.generate_new_master_key())
            .unwrap();

        let data_key = master_key.generate_encryption_key();
        let mut meta = kvenginepb::EncryptionMeta::default();
        meta.set_keyspace_id(keyspace_id);

        let mut mk = kvenginepb::MasterKey::default();
        mk.vendor = config.vendor;
        mk.cmek_id = config.key_id;
        mk.region = config.region;
        mk.endpoint = config.endpoint;
        mk.ciphertext = master_key_ciphertext.to_vec();
        set_master_key_encryption_context(&mut mk, &config.encryption_context);
        meta.set_master_key(mk);

        meta.mut_current().set_data_key_id(data_key.get_key_id());
        let mut dk = kvenginepb::DataKey::new();
        dk.set_ciphertext(data_key.export());
        meta.mut_data_keys().insert(data_key.get_key_id(), dk);
        (meta, data_key)
    }

    fn add_test_data_key(meta: &mut kvenginepb::EncryptionMeta) -> EncryptionKey {
        let master_key = MasterKeyConfig {
            key_id: meta.get_master_key().get_cmek_id().to_owned(),
            vendor: meta.get_master_key().get_vendor().to_owned(),
            region: meta.get_master_key().get_region().to_owned(),
            endpoint: meta.get_master_key().get_endpoint().to_owned(),
            cipher_text: base64::encode(meta.get_master_key().get_ciphertext()),
            encryption_context: master_key_encryption_context(meta.get_master_key()),
        };
        let master_key = new_test_runtime()
            .block_on(master_key.decrypt(false /* is_legacy */))
            .unwrap();
        let data_key = master_key.generate_encryption_key();
        let mut dk = kvenginepb::DataKey::new();
        dk.set_ciphertext(data_key.export());
        meta.mut_data_keys().insert(data_key.get_key_id(), dk);
        data_key
    }

    #[test]
    fn test_master_key_gen() {
        let mut config = MasterKeyConfig::default();
        config.vendor = "test".to_owned();
        let runtime = new_test_runtime();
        let (master_key, encrypted_key) =
            runtime.block_on(config.generate_new_master_key()).unwrap();
        config.cipher_text = base64::encode(encrypted_key.to_vec());
        let decoded_master_key = runtime
            .block_on(config.decrypt(false /* is_legacy */))
            .unwrap();
        assert_eq!(master_key.export(), decoded_master_key.export());
    }

    #[test]
    fn test_rewrap_master_key() {
        let mut config = MasterKeyConfig::default();
        config.vendor = "test".to_owned();
        config.key_id = "new-cmek".to_owned();
        let runtime = new_test_runtime();
        let master_key_plaintext = vec![7u8; 32];
        let encrypted_key = runtime
            .block_on(config.rewrap_master_key(&master_key_plaintext))
            .unwrap();
        config.cipher_text = base64::encode(encrypted_key.to_vec());

        let decoded_master_key = runtime
            .block_on(config.decrypt(false /* is_legacy */))
            .unwrap();
        assert_eq!(decoded_master_key.export().as_ref(), master_key_plaintext);
    }

    #[test]
    fn test_encryption_key_manager() {
        let mut config = MasterKeyConfig::default();
        config.vendor = "test".to_owned();
        let (master_key, master_key_ciphertext) = new_test_runtime()
            .block_on(config.generate_new_master_key())
            .unwrap();

        let data_key1 = master_key.generate_encryption_key();
        let data_key2 = master_key.generate_encryption_key();
        let keyspace_id = 100;

        let mut m = kvenginepb::EncryptionMeta::default();
        m.set_keyspace_id(keyspace_id);

        let mut mk = kvenginepb::MasterKey::default();
        mk.vendor = config.vendor.clone();
        mk.ciphertext = master_key_ciphertext.to_vec();
        m.set_master_key(mk);

        m.mut_current().data_key_id = data_key2.get_key_id();
        for k in [&data_key1, &data_key2] {
            let mut dk = kvenginepb::DataKey::new();
            dk.set_ciphertext(k.export());
            m.mut_data_keys().insert(k.get_key_id(), dk);
        }

        let mgr = Arc::new(EncryptionKeyManager::new());
        let k = current_data_key_from_encryption_meta_bytes(
            mgr.clone(),
            &m.write_to_bytes().unwrap(),
            None,
        )
        .expect("failed to get current key");
        let meta = mgr.encryption_meta_by_keyspace(keyspace_id).unwrap();
        assert_eq!(meta.get_keyspace_id(), keyspace_id);
        assert_eq!(meta.get_master_key().get_vendor(), config.vendor);
        assert_eq!(k.core.plain_text, data_key2.core.plain_text);

        // Test fetching data key by keyspace.
        let kk = mgr
            .current_key_by_keyspace(keyspace_id)
            .expect("get key should succeed")
            .expect("keyspace should have encryption key");
        assert_eq!(kk.core.plain_text, data_key2.core.plain_text);

        let err = mgr.current_key_by_keyspace(keyspace_id + 1).unwrap_err();
        assert!(matches!(
            err,
            EncryptionKeyError::EncryptionInfoUnknownForKeyspace(_)
        ));
        mgr.mark_keyspace_as_unencrypted(keyspace_id + 1);
        assert!(
            mgr.current_key_by_keyspace(keyspace_id + 1)
                .unwrap()
                .is_none()
        );

        // Test switching keys by encryption header.
        for dk in [&data_key1, &data_key2] {
            assert_eq!(
                k.switch_if_header_mismatch(dk.encryption_header())
                    .unwrap()
                    .core
                    .plain_text,
                dk.core.plain_text
            )
        }

        let err = k
            .switch_if_header_mismatch(master_key.generate_encryption_key().encryption_header())
            .unwrap_err();
        assert!(matches!(err, EncryptionKeyError::DataKeyMissing(_, _)));

        // Ensure that `keyspace_id` is set on `data_key1`.
        let data_key1 = k
            .switch_if_header_mismatch(data_key1.encryption_header())
            .unwrap();
        assert!(matches!(
            mgr.current_key_by_shard(5),
            Err(EncryptionKeyError::NoDataKeyForShard(_))
        ));
        mgr.register_current_key_for_shard(5, data_key1.clone());
        mgr.current_key_by_shard(5).unwrap();
        assert_eq!(
            mgr.current_key_by_shard(5).unwrap().core.plain_text,
            data_key1.core.plain_text
        );
        mgr.deregister_current_key_for_shard(5);
        assert!(matches!(
            mgr.current_key_by_shard(5),
            Err(EncryptionKeyError::NoDataKeyForShard(_))
        ));
    }

    #[test]
    fn test_restored_config_replaces_initial_cached_meta() {
        let target_keyspace_id = 42;
        let source_keyspace_id = 7;

        let (mut target_meta, target_current_key) = build_test_encryption_meta(target_keyspace_id);
        target_meta.mut_current().set_file_id(200);

        let (mut incoming_meta, incoming_current_key) = loop {
            let (meta, key) = build_test_encryption_meta(source_keyspace_id);
            if key.get_key_id() != target_current_key.get_key_id() {
                break (meta, key);
            }
        };
        incoming_meta.mut_current().set_file_id(100);

        let mgr = Arc::new(EncryptionKeyManager::new());
        let cached_key = current_data_key_from_encryption_meta_bytes(
            mgr.clone(),
            &target_meta.write_to_bytes().unwrap(),
            None,
        )
        .expect("failed to register target keyspace meta");
        assert_eq!(
            cached_key.core.plain_text,
            target_current_key.core.plain_text
        );

        let restored_key = current_data_key_from_encryption_meta_bytes(
            mgr.clone(),
            &incoming_meta.write_to_bytes().unwrap(),
            Some(target_keyspace_id),
        )
        .expect("failed to get current key from incoming restore meta");

        assert_eq!(restored_key.keyspace_id, Some(target_keyspace_id));
        assert_eq!(
            restored_key.core.plain_text,
            incoming_current_key.core.plain_text
        );

        let cached_meta = mgr.encryption_meta_by_keyspace(target_keyspace_id).unwrap();
        assert_eq!(cached_meta.get_keyspace_id(), source_keyspace_id);
        assert_eq!(cached_meta.get_current().get_file_id(), 100);
        assert_eq!(
            cached_meta.get_current().get_data_key_id(),
            incoming_current_key.get_key_id(),
        );

        let current_key = mgr
            .current_key_by_keyspace(target_keyspace_id)
            .expect("get key should succeed")
            .expect("keyspace should have encryption key");
        assert_eq!(
            current_key.core.plain_text,
            incoming_current_key.core.plain_text
        );
    }

    #[test]
    fn test_rotated_config_replaces_restored_cached_meta() {
        let keyspace_id = 55;
        let (mut initial_meta, _initial_key) = build_test_encryption_meta(keyspace_id);
        initial_meta.mut_current().set_file_id(100);

        let source_keyspace_id = 7;
        let (mut restore_meta, _restore_current_key) =
            build_test_encryption_meta(source_keyspace_id);
        restore_meta.mut_current().set_file_id(50);

        let (mut rotated_meta, rotated_key) = build_test_encryption_meta(keyspace_id);
        rotated_meta.mut_current().set_file_id(200);
        add_test_data_key(&mut rotated_meta);

        let mgr = Arc::new(EncryptionKeyManager::new());
        current_data_key_from_encryption_meta_bytes(
            mgr.clone(),
            &initial_meta.write_to_bytes().unwrap(),
            None,
        )
        .expect("failed to register initial meta");

        current_data_key_from_encryption_meta_bytes(
            mgr.clone(),
            &restore_meta.write_to_bytes().unwrap(),
            Some(keyspace_id),
        )
        .expect("failed to register restore meta");

        let rotated_current_key = current_data_key_from_encryption_meta_bytes(
            mgr.clone(),
            &rotated_meta.write_to_bytes().unwrap(),
            None,
        )
        .expect("failed to register rotated meta");
        assert_eq!(
            rotated_current_key.core.plain_text,
            rotated_key.core.plain_text
        );

        let cached_meta = mgr.encryption_meta_by_keyspace(keyspace_id).unwrap();
        assert_eq!(cached_meta.get_current().get_file_id(), 200);
        assert_eq!(
            cached_meta.get_current().get_data_key_id(),
            rotated_key.get_key_id()
        );
    }

    #[test]
    fn test_invalid_encryption_meta_bytes_return_error() {
        let mgr = Arc::new(EncryptionKeyManager::new());
        let err = current_data_key_from_encryption_meta_bytes(mgr, b"not-a-valid-meta", None)
            .expect_err("invalid bytes should return error");
        assert!(matches!(err, EncryptionKeyError::InvalidEncryptionMeta(_)));
    }

    #[test]
    fn test_keyspace_encryption_config_pd_value_round_trip() {
        let encryption_context = BTreeMap::from([
            ("ExternalId".to_owned(), "customer-42".to_owned()),
            ("tenant".to_owned(), "acme".to_owned()),
        ]);
        let cfg = KeyspaceEncryptionConfig::enabled(
            Some("arn:aws:kms:us-west-2:123456:key/abc-def".to_owned()),
            Some("aws".to_owned()),
            Some("us-west-2".to_owned()),
            Some("https://kms.example".to_owned()),
            encryption_context.clone(),
        );

        let pd_value = cfg.to_pd_config_value().unwrap();
        let parsed = KeyspaceEncryptionConfig::from_pd_config_value(&pd_value).unwrap();

        assert!(parsed.enabled);
        assert_eq!(parsed.cmek_id, cfg.cmek_id);
        assert_eq!(parsed.vendor, cfg.vendor);
        assert_eq!(parsed.region, cfg.region);
        assert_eq!(parsed.endpoint, cfg.endpoint);
        assert_eq!(parsed.encryption_context, encryption_context);
    }

    #[test]
    fn test_drop_unused_encryption_key_manager_in_async_context() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            let mgr = EncryptionKeyManager::new();
            drop(mgr);
        });
    }

    #[test]
    fn test_drop_encryption_key_manager_with_cached_entry_in_async_context() {
        let (meta, _) = build_test_encryption_meta(888);
        let meta_bytes = meta.write_to_bytes().unwrap();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            let mgr = Arc::new(EncryptionKeyManager::new());
            let key = current_data_key_from_encryption_meta_bytes(mgr.clone(), &meta_bytes, None)
                .expect("should register encryption meta");
            drop(key);
            drop(mgr);
        });
    }

    #[test]
    fn test_unencrypted_key() {
        let encryption_key = EncryptionKey::new_unencrypted_key();
        let mut encrypted = vec![];
        encryption_key.encrypt(b"hello", 123, 12, &mut encrypted);
        assert_eq!(encrypted, b"hello");

        let mut decrypted = vec![];
        encryption_key.decrypt(&encrypted, 123, 12, &mut decrypted);
        assert_eq!(decrypted, b"hello");
    }

    #[test]
    fn test_get_or_decrypt_master_key() {
        // Setup: generate a test master key and encryption meta
        let mut config = MasterKeyConfig::default();
        config.vendor = "test".to_owned();
        let rt = new_test_runtime();
        let (master_key, master_key_ciphertext) =
            rt.block_on(config.generate_new_master_key()).unwrap();

        let keyspace_id = 200;
        let mut m = kvenginepb::EncryptionMeta::default();
        m.set_keyspace_id(keyspace_id);

        let mut mk = kvenginepb::MasterKey::default();
        mk.vendor = config.vendor.clone();
        mk.ciphertext = master_key_ciphertext.to_vec();
        m.set_master_key(mk);

        let data_key = master_key.generate_encryption_key();
        m.mut_current().data_key_id = data_key.get_key_id();
        let mut dk = kvenginepb::DataKey::new();
        dk.set_ciphertext(data_key.export());
        m.mut_data_keys().insert(data_key.get_key_id(), dk);

        // Test: get_or_decrypt_master_key should return the correct master key
        let mgr = Arc::new(EncryptionKeyManager::new());
        let decrypted_master_key = mgr.get_or_decrypt_master_key(&m).unwrap();

        // Verify: the decrypted master key should be able to generate valid data keys
        let new_data_key = decrypted_master_key.generate_encryption_key();
        let mut test_data = vec![];
        new_data_key.encrypt(b"test data", 456, 78, &mut test_data);

        // Re-decrypt the new data key using the master key export and verify
        let reloaded_key = decrypted_master_key
            .decrypt_encryption_key(&new_data_key.export())
            .unwrap();
        let mut decrypted_data = vec![];
        reloaded_key.decrypt(&test_data, 456, 78, &mut decrypted_data);
        assert_eq!(decrypted_data, b"test data");

        // Verify: calling get_or_decrypt_master_key again returns cached entry
        let decrypted_master_key2 = mgr.get_or_decrypt_master_key(&m).unwrap();
        assert_eq!(
            decrypted_master_key.export(),
            decrypted_master_key2.export()
        );
    }

    #[test]
    fn test_encryption_meta_roundtrip() {
        // Setup: create a complete encryption meta with master key and data keys
        let mut config = MasterKeyConfig::default();
        config.vendor = "test".to_owned();
        let rt = new_test_runtime();
        let (master_key, master_key_ciphertext) =
            rt.block_on(config.generate_new_master_key()).unwrap();

        let keyspace_id = 300;
        let mut original_meta = kvenginepb::EncryptionMeta::default();
        original_meta.set_keyspace_id(keyspace_id);

        let mut mk = kvenginepb::MasterKey::default();
        mk.vendor = config.vendor.clone();
        mk.region = "us-west-2".to_owned();
        mk.ciphertext = master_key_ciphertext.to_vec();
        original_meta.set_master_key(mk);

        // Add multiple data keys
        let data_key1 = master_key.generate_encryption_key();
        let data_key2 = master_key.generate_encryption_key();

        for key in [&data_key1, &data_key2] {
            let mut dk = kvenginepb::DataKey::new();
            dk.set_ciphertext(key.export());
            original_meta.mut_data_keys().insert(key.get_key_id(), dk);
        }

        // Set current epoch
        let mut current_epoch = kvenginepb::EncryptionEpoch::default();
        current_epoch.set_file_id(12345);
        current_epoch.set_data_key_id(data_key2.get_key_id());
        current_epoch.set_created_at(1000);
        original_meta.set_current(current_epoch);

        // Serialize to bytes
        let meta_bytes = original_meta.write_to_bytes().unwrap();

        // Deserialize and verify all fields match
        let mut loaded_meta = kvenginepb::EncryptionMeta::default();
        loaded_meta.merge_from_bytes(&meta_bytes).unwrap();

        assert_eq!(loaded_meta.keyspace_id, original_meta.keyspace_id);
        assert_eq!(
            loaded_meta.get_master_key().vendor,
            original_meta.get_master_key().vendor
        );
        assert_eq!(
            loaded_meta.get_master_key().region,
            original_meta.get_master_key().region
        );
        assert_eq!(
            loaded_meta.get_master_key().ciphertext,
            original_meta.get_master_key().ciphertext
        );
        assert_eq!(
            loaded_meta.get_current().file_id,
            original_meta.get_current().file_id
        );
        assert_eq!(
            loaded_meta.get_current().data_key_id,
            original_meta.get_current().data_key_id
        );
        assert_eq!(loaded_meta.data_keys.len(), original_meta.data_keys.len());

        // Verify data keys can be decrypted correctly after roundtrip
        let mgr = Arc::new(EncryptionKeyManager::new());
        let decrypted_master_key = mgr.get_or_decrypt_master_key(&loaded_meta).unwrap();

        for (key_id, dk) in loaded_meta.get_data_keys() {
            let loaded_data_key = decrypted_master_key
                .decrypt_encryption_key(&dk.ciphertext)
                .unwrap();
            assert_eq!(loaded_data_key.get_key_id(), *key_id);

            // Verify encryption/decryption works
            let mut encrypted = vec![];
            loaded_data_key.encrypt(b"roundtrip test", 999, 1, &mut encrypted);
            let mut decrypted = vec![];
            loaded_data_key.decrypt(&encrypted, 999, 1, &mut decrypted);
            assert_eq!(decrypted, b"roundtrip test");
        }
    }

    #[test]
    fn test_inactive_keyspace_gives_up_master_key_retry() {
        let keyspace_id = 777;
        let mut meta = kvenginepb::EncryptionMeta::default();
        meta.set_keyspace_id(keyspace_id);

        let mut mk = kvenginepb::MasterKey::default();
        mk.vendor = "aws".to_owned();
        mk.cmek_id = "deleted-keyspace-cmek".to_owned();
        mk.region = "us-west-2".to_owned();
        mk.ciphertext = b"not-a-real-ciphertext".to_vec();
        meta.set_master_key(mk);

        let mut dk = kvenginepb::DataKey::new();
        let mut fake_ciphertext = vec![KEY_TYPE_AES_256_CTR];
        fake_ciphertext.extend_from_slice(&[0u8; 32]);
        dk.set_ciphertext(fake_ciphertext);
        meta.mut_current().set_data_key_id(1);
        meta.mut_data_keys().insert(1, dk);

        let mgr = Arc::new(EncryptionKeyManager::new());
        mgr.set_keyspace_retry_checker(Arc::new(move |id| {
            if id == keyspace_id {
                KeyspaceRetryState::Inactive
            } else {
                KeyspaceRetryState::Unknown
            }
        }));

        let key = current_data_key_from_encryption_meta_bytes(
            mgr.clone(),
            &meta.write_to_bytes().unwrap(),
            None,
        )
        .expect("inactive keyspace can still surface a placeholder key");
        assert!(!key.is_ready());

        let err = mgr
            .current_key_by_keyspace(keyspace_id)
            .expect_err("inactive keyspace should remain unavailable");
        assert!(matches!(
            err,
            EncryptionKeyError::MasterKeyUnavailable(ref msg)
                if msg.contains("inactive in PD")
        ));
    }
}
