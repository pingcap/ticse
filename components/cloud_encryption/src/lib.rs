// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

mod metrics;

use std::{
    io::{Error as IoError, ErrorKind},
    ops::Deref,
    sync::{Arc, Mutex, RwLock},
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
use sha2::Digest;
use strum::{Display, EnumString};
use thiserror::Error;
use tikv_util::{defer, info, time::Instant, warn};
use zeroize::Zeroize;

use crate::metrics::*;

type Hmac256 = Hmac<sha2::Sha256>;
use kvproto::encryptionpb::MasterKeyKms;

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

pub type Result<T> = std::result::Result<T, EncryptionKeyError>;

#[derive(Debug, Error)]
pub enum EncryptionKeyError {
    #[error("Invalid exported key type {0}")]
    InvalidKeyType(u8),

    #[error("Invalid exported key length {key_len} for type {key_type}")]
    InvalidKeyLength { key_len: usize, key_type: u8 },

    #[error("Requested data key {0} missing in keyspace {1}")]
    DataKeyMissing(u32, u32),

    #[error("No data key found for shard {0}")]
    NoDataKeyForShard(u64),

    #[error("Encryption info unknown for keyspace {0}")]
    EncryptionInfoUnknownForKeyspace(u32),

    #[error("Unsupported KMS vendor: {0}")]
    UnsupportedVendor(String),

    #[error(transparent)]
    Cloud(#[from] cloud::Error),
}

#[derive(Clone, Default, Debug, Serialize, Deserialize)]
pub struct KeyspaceEncryptionConfig {
    pub enabled: bool,
    pub cmek_id: Option<String>,
    pub vendor: Option<String>,
    pub region: Option<String>,
    pub endpoint: Option<String>,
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

    // Returns the encryption key that matches the given encryption header.
    // Fetch from the key manager if necessary.
    pub fn switch_if_header_mismatch(&self, encryption_header: u32) -> Result<Self> {
        if self.encryption_header() == encryption_header {
            Ok(self.clone())
        } else {
            ENCRYPTION_KEY_SWITCH_COUNTER.inc();
            let m = self.key_manager.clone().unwrap();
            let key = m.get_data_key_by_header(
                self.keyspace_id.expect("keyspace id should be set"),
                encryption_header,
            )?;
            assert_eq!(key.encryption_header(), encryption_header);
            Ok(key.with_key_manager(m))
        }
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
}

impl MasterKeyConfig {
    pub fn override_from_env(&mut self) {
        Self::env_or_default("CSE_MASTER_KEY_ID", &mut self.key_id);
        Self::env_or_default("CSE_MASTER_KEY_CIPHER_TEXT", &mut self.cipher_text);
        Self::env_or_default("CSE_MASTER_KEY_VENDOR", &mut self.vendor);
        Self::env_or_default("AWS_REGION", &mut self.region);
    }

    const TEST_CIPHERTEXT_MAGIC: [u8; 4] = *b"TST1";
    const TEST_CIPHERTEXT_KEY_ID_HASH_LEN: usize = 8;
    const TEST_MASTER_KEY_PLAINTEXT_LEN: usize = 32;
    const TEST_CIPHERTEXT_LEN: usize = Self::TEST_CIPHERTEXT_MAGIC.len()
        + Self::TEST_CIPHERTEXT_KEY_ID_HASH_LEN
        + Self::TEST_MASTER_KEY_PLAINTEXT_LEN;

    fn test_key_id_hash8(key_id: &str) -> [u8; Self::TEST_CIPHERTEXT_KEY_ID_HASH_LEN] {
        let digest = sha2::Sha256::digest(key_id.as_bytes());
        let mut out = [0u8; Self::TEST_CIPHERTEXT_KEY_ID_HASH_LEN];
        out.copy_from_slice(&digest[..Self::TEST_CIPHERTEXT_KEY_ID_HASH_LEN]);
        out
    }

    fn test_pack_ciphertext(
        key_id: &str,
        plaintext: &[u8; Self::TEST_MASTER_KEY_PLAINTEXT_LEN],
    ) -> Vec<u8> {
        let mut out = Vec::with_capacity(Self::TEST_CIPHERTEXT_LEN);
        out.extend_from_slice(&Self::TEST_CIPHERTEXT_MAGIC);
        out.extend_from_slice(&Self::test_key_id_hash8(key_id));
        out.extend_from_slice(plaintext);
        out
    }

    fn test_unpack_ciphertext(
        key_id: &str,
        ciphertext: &[u8],
    ) -> Result<[u8; Self::TEST_MASTER_KEY_PLAINTEXT_LEN]> {
        if ciphertext.len() == Self::TEST_CIPHERTEXT_LEN
            && ciphertext[0..Self::TEST_CIPHERTEXT_MAGIC.len()] == Self::TEST_CIPHERTEXT_MAGIC
        {
            let expected_hash = Self::test_key_id_hash8(key_id);
            let hash_start = Self::TEST_CIPHERTEXT_MAGIC.len();
            let hash_end = hash_start + Self::TEST_CIPHERTEXT_KEY_ID_HASH_LEN;
            if ciphertext[hash_start..hash_end] != expected_hash {
                return Err(cloud::Error::KmsError(KmsError::WrongMasterKey(Box::new(
                    IoError::new(ErrorKind::Other, "test KMS wrong master key"),
                )))
                .into());
            }
            let mut plaintext = [0u8; Self::TEST_MASTER_KEY_PLAINTEXT_LEN];
            plaintext.copy_from_slice(&ciphertext[hash_end..]);
            return Ok(plaintext);
        }

        // Backward compatibility: old test KMS format stores plaintext
        // directly without binding to key_id.
        if ciphertext.len() != Self::TEST_MASTER_KEY_PLAINTEXT_LEN {
            return Err(
                cloud::Error::KmsError(KmsError::Other(Box::new(IoError::new(
                    ErrorKind::Other,
                    format!(
                        "invalid test KMS master key ciphertext length: {}",
                        ciphertext.len()
                    ),
                ))))
                .into(),
            );
        }
        let mut plaintext = [0u8; Self::TEST_MASTER_KEY_PLAINTEXT_LEN];
        plaintext.copy_from_slice(ciphertext);
        Ok(plaintext)
    }

    fn env_or_default(name: &str, val: &mut String) {
        if let Ok(v) = std::env::var(name) {
            *val = v;
        }
    }

    /// Generates a new master key and its encrypted form using the configured
    /// KMS vendor.
    pub async fn generate_new_master_key(&self) -> Result<(MasterKey, cloud::EncryptedKey)> {
        let start = Instant::now_coarse();
        defer! {
            MASTER_KEY_OPS_DURATION.generate.observe(start.saturating_elapsed().as_secs_f64())
        };
        let vendor = self.vendor.parse::<KmsVendor>();
        match vendor {
            Ok(KmsVendor::Aws) => {
                let mut kms_cfg = MasterKeyKms::default();
                kms_cfg.key_id = self.key_id.clone();
                kms_cfg.vendor = self.vendor.clone();
                kms_cfg.endpoint = self.endpoint.clone();
                kms_cfg.region = self.region.clone();

                let conf = cloud::kms::Config::from_proto(kms_cfg)?;
                let kms = aws::AwsKms::new(conf)?;
                let cmek_id = self.key_id.clone();
                let region = self.region.clone();
                let endpoint = self.endpoint.clone();
                let key_pair = kms.generate_data_key().await.map_err(|e| {
                    warn!(
                        "[CMEK] failed to generate master key via AWS KMS";
                        "cmek_id" => cmek_id,
                        "region" => region,
                        "endpoint" => endpoint,
                        "err" => ?e,
                    );
                    e
                })?;

                let master_key = MasterKey::new(key_pair.plaintext.as_slice());
                let master_key_ciphertext =
                    cloud::EncryptedKey::new(key_pair.encrypted.into_inner()).unwrap();
                Ok((master_key, master_key_ciphertext))
            }
            Ok(KmsVendor::Aliyun) => {
                // TODO: support Aliyun master key generation.
                Err(EncryptionKeyError::UnsupportedVendor(self.vendor.clone()))
            }
            Ok(KmsVendor::Test) => {
                let mut plaintext = [0u8; Self::TEST_MASTER_KEY_PLAINTEXT_LEN];
                rand::thread_rng().fill_bytes(&mut plaintext);
                let ciphertext = Self::test_pack_ciphertext(&self.key_id, &plaintext);
                let encrypted = cloud::EncryptedKey::new(ciphertext)?;
                Ok((MasterKey::new(&plaintext), encrypted))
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
                MASTER_KEY_OPS_DURATION.decrypt.observe(elapsed);
            }
        });

        let vendor = self.vendor.parse::<KmsVendor>();
        match vendor {
            Ok(KmsVendor::Aws) => {
                let mut kms_cfg = MasterKeyKms::default();
                kms_cfg.key_id = self.key_id.clone();
                kms_cfg.vendor = self.vendor.clone();
                kms_cfg.endpoint = self.endpoint.clone();
                kms_cfg.region = self.region.clone();
                let conf = cloud::kms::Config::from_proto(kms_cfg)?;
                let aws_kms = aws::AwsKms::new(conf)?;
                let encrypted_key =
                    cloud::EncryptedKey::new(base64::decode(&self.cipher_text).unwrap()).unwrap();
                let master_key_plain_text = aws_kms.decrypt_data_key(&encrypted_key).await?;
                Ok(MasterKey::new(&master_key_plain_text))
            }
            Ok(KmsVendor::Aliyun) => {
                let master_key_plain_text =
                    aliyun::decrypt_master_key(&self.cipher_text, &self.region)
                        .await
                        .map_err(|e| cloud::Error::KmsError(KmsError::Other(Box::new(e))))?;
                Ok(MasterKey::new(&master_key_plain_text))
            }
            Ok(KmsVendor::Test) => {
                if self.cipher_text.is_empty() {
                    return Err(
                        cloud::Error::KmsError(KmsError::Other(Box::new(IoError::new(
                            ErrorKind::Other,
                            "test KMS missing master key ciphertext",
                        ))))
                        .into(),
                    );
                }
                let cipher_bytes = base64::decode(&self.cipher_text)
                    .map_err(|e| cloud::Error::Other(Box::new(e)))?;
                let plaintext = Self::test_unpack_ciphertext(&self.key_id, &cipher_bytes)?;
                Ok(MasterKey::new(&plaintext))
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
        }
    }

    /// Re-encrypts the existing encrypted master key (cipher_text) with the
    /// destination KMS config, keeping the master key plaintext unchanged.
    ///
    /// Used for rotating CMEK (KMS key ID) without changing data keys.
    pub async fn reencrypt_to(&self, dst: &MasterKeyConfig) -> Result<cloud::EncryptedKey> {
        let start = Instant::now_coarse();
        defer! {
            MASTER_KEY_OPS_DURATION
                .reencrypt
                .observe(start.saturating_elapsed().as_secs_f64())
        };

        let src_vendor = self
            .vendor
            .parse::<KmsVendor>()
            .map_err(|_| EncryptionKeyError::UnsupportedVendor(self.vendor.clone()))?;
        let dst_vendor = dst
            .vendor
            .parse::<KmsVendor>()
            .map_err(|_| EncryptionKeyError::UnsupportedVendor(dst.vendor.clone()))?;
        if src_vendor != dst_vendor {
            return Err(EncryptionKeyError::UnsupportedVendor(format!(
                "unsupported KMS vendor transition: {} -> {}",
                self.vendor, dst.vendor
            )));
        }

        match src_vendor {
            KmsVendor::Aws => {
                let mut kms_cfg = MasterKeyKms::default();
                kms_cfg.key_id = dst.key_id.clone();
                kms_cfg.vendor = dst.vendor.clone();
                kms_cfg.endpoint = dst.endpoint.clone();
                kms_cfg.region = dst.region.clone();
                let conf = cloud::kms::Config::from_proto(kms_cfg)?;
                let aws_kms = aws::AwsKms::new(conf)?;

                let encrypted_key_bytes = base64::decode(&self.cipher_text)
                    .map_err(|e| cloud::Error::Other(Box::new(e)))?;
                let encrypted_key = cloud::EncryptedKey::new(encrypted_key_bytes)?;
                let reencrypted = aws_kms
                    .reencrypt_data_key(&encrypted_key, &self.key_id, &dst.key_id)
                    .await?;
                cloud::EncryptedKey::new(reencrypted).map_err(EncryptionKeyError::from)
            }
            KmsVendor::Test => {
                if self.cipher_text.is_empty() {
                    return Err(
                        cloud::Error::KmsError(KmsError::Other(Box::new(IoError::new(
                            ErrorKind::Other,
                            "test KMS missing master key ciphertext",
                        ))))
                        .into(),
                    );
                }

                let cipher_bytes = base64::decode(&self.cipher_text)
                    .map_err(|e| cloud::Error::Other(Box::new(e)))?;
                let plaintext = Self::test_unpack_ciphertext(&self.key_id, &cipher_bytes)?;
                let new_cipher = Self::test_pack_ciphertext(&dst.key_id, &plaintext);
                cloud::EncryptedKey::new(new_cipher).map_err(EncryptionKeyError::from)
            }
            KmsVendor::Aliyun => Err(EncryptionKeyError::UnsupportedVendor(self.vendor.clone())),
        }
    }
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

impl MasterKeyCore {
    pub fn generate_encryption_key(&self) -> EncryptionKey {
        let mut rng = rand::thread_rng();
        let mut plain_text = vec![0u8; 32];
        rng.fill_bytes(&mut plain_text[..]);
        let cipher_text =
            symm::encrypt(Cipher::aes_256_ctr(), &self.master_key, None, &plain_text).unwrap();
        EncryptionKey::new(cipher_text, plain_text, KEY_TYPE_AES_256_CTR)
    }

    pub fn decrypt_encryption_key(&self, mut exported: &[u8]) -> Result<EncryptionKey> {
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
            return Ok(EncryptionKey::new_unencrypted_key());
        }

        if key_type == KEY_TYPE_AES_256_CTR_LEGACY {
            let key_ver = exported.get_u32();
            assert!(key_ver == 0);
        }
        let cipher_text = exported.to_vec();
        let plain_text =
            symm::decrypt(Cipher::aes_256_ctr(), &self.master_key, None, &cipher_text).unwrap();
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

use std::hash::{Hash, Hasher};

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
) -> Result<EncryptionKey> {
    let key = m.register_encryption_meta_if_needed(encryption_meta_bytes);
    key.map(|k| k.with_key_manager(m))
}

/// A singleton that manages encryption keys across all keyspaces.
pub struct EncryptionKeyManager {
    // Tokio runtime for handling KMS operations (master key decryption).
    runtime: Arc<tokio::runtime::Runtime>,

    // Global master key cache keyed by encrypted master key ciphertext.
    //
    // This allows warming up master keys without registering keyspace
    // encryption metadata.
    master_key_cache: Arc<MasterKeyCache>,

    // shard_id -> (keyspace_id, data_key_id)
    shard_to_current_key: DashMap<u64, EncryptionKeyRef>,

    // keyspace_id -> keyspace encryption entry
    keyspace_to_encryption_entry: DashMap<u32, Arc<KeyspaceEncryptionEntry>>,

    // Keyspaces that are known to have no encryption.
    unencrypted_keyspaces: DashSet<u32>,
}

impl Default for EncryptionKeyManager {
    fn default() -> Self {
        Self::new()
    }
}

impl EncryptionKeyManager {
    pub fn new() -> Self {
        let runtime = Arc::new(
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .thread_name("encryption-manager")
                .enable_all()
                .build()
                .unwrap(),
        );

        let master_key_cache = Arc::new(MasterKeyCache::new(runtime.clone()));

        Self {
            runtime,
            master_key_cache,
            shard_to_current_key: DashMap::new(),
            keyspace_to_encryption_entry: DashMap::new(),
            unencrypted_keyspaces: DashSet::new(),
        }
    }

    /// Decrypts (or returns cached) master key without registering keyspace
    /// encryption metadata.
    ///
    /// Intended for control-plane warmups (e.g. rollout prefetch).
    pub fn decrypt_master_key_only(
        &self,
        keyspace_id: u32,
        master_key: &kvenginepb::MasterKey,
    ) -> Result<Arc<MasterKey>> {
        self.master_key_cache
            .decrypt_master_key(keyspace_id, master_key)
    }

    /// Registers the given `EncryptionMeta` if it's newer than the cached
    /// version, and returns the current data key.
    fn register_encryption_meta_if_needed(
        &self,
        encryption_meta_bytes: &[u8],
    ) -> Result<EncryptionKey> {
        let mut incoming = kvenginepb::EncryptionMeta::default();
        incoming.merge_from_bytes(encryption_meta_bytes).unwrap();

        self.unencrypted_keyspaces
            .remove(&incoming.get_keyspace_id());

        let entry = self
            .keyspace_to_encryption_entry
            .entry(incoming.keyspace_id)
            .or_insert_with(|| {
                Arc::new(KeyspaceEncryptionEntry::new(
                    &incoming,
                    self.master_key_cache.clone(),
                ))
            })
            .clone();
        entry.update_meta_if_newer(&incoming);

        let data_key = entry.get_data_key(incoming.get_current().data_key_id)?;
        Ok(data_key)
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
            let data_key_id = {
                let meta = entry.meta.read().unwrap();
                meta.get_current().data_key_id
            };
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
                    m,
                    self.master_key_cache.clone(),
                ))
            })
            .clone();
        entry.decrypt_master_key(m)
    }

    /// Returns a reference to the internal runtime used for KMS operations.
    pub fn get_runtime(&self) -> &Arc<tokio::runtime::Runtime> {
        &self.runtime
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
            ENCRYPTION_DATA_FORMAT_LEGACY => {
                // We don't expect the encryption key manager to manage
                // V1 format keys.
                panic!("unexpected V1 encryption key format");
            }
            ENCRYPTION_DATA_FORMAT => {
                let data_key_id = encryption_header & 0x00FF_FFFF;
                let entry = self.keyspace_to_encryption_entry.get(&keyspace_id).unwrap();
                entry.get_data_key(data_key_id)
            }
            _ => unreachable!(),
        }
    }
}

/// Holds all encryption-related info for a single keyspace.
///
/// It handles the caching and lookup of encryption metadata, data keys,
/// and master keys.
struct KeyspaceEncryptionEntry {
    // meta is read-often, updated on rotation
    meta: RwLock<Arc<EncryptionMeta>>,

    // data_key_id -> key (fast reads)
    data_key_cache: DashMap<u32, EncryptionKey>,

    master_key_cache: Arc<MasterKeyCache>,
}

impl KeyspaceEncryptionEntry {
    pub fn new(encryption_meta: &EncryptionMeta, master_key_cache: Arc<MasterKeyCache>) -> Self {
        Self {
            meta: RwLock::new(Arc::new(encryption_meta.clone())),
            data_key_cache: DashMap::new(),
            master_key_cache,
        }
    }

    pub fn update_meta_if_newer(&self, incoming: &kvenginepb::EncryptionMeta) {
        let mut g = self.meta.write().unwrap();
        let old_file_id = g.current.as_ref().map(|e| e.file_id).unwrap_or(0);
        let new_file_id = incoming.current.as_ref().map(|e| e.file_id).unwrap_or(0);
        if new_file_id > old_file_id {
            *g = Arc::new(incoming.clone());
        }
    }

    /// Retrieves or decrypts the data key from metadata and caches it.
    fn get_data_key(&self, data_key_id: u32) -> Result<EncryptionKey> {
        if let Some(key) = self.data_key_cache.get(&data_key_id) {
            return Ok(key.value().clone());
        }
        let start = Instant::now_coarse();
        defer!({
            ENCRYPTION_KEY_GET_DURATION.observe(start.saturating_elapsed().as_secs_f64());
        });
        let m = self.meta.read().unwrap();
        let data_key = m
            .data_keys
            .get(&data_key_id)
            .ok_or_else(|| EncryptionKeyError::DataKeyMissing(data_key_id, m.keyspace_id))?;

        let master_key = self.decrypt_master_key(&m)?;
        master_key
            .decrypt_encryption_key(&data_key.ciphertext)
            .map(|key| {
                let key = key.with_keyspace_id(m.keyspace_id);
                self.data_key_cache.insert(data_key_id, key.clone());
                key
            })
    }

    /// Decrypts the master key from the given `EncryptionMeta`.
    ///
    /// If the decrypted master key is already cached, it is returned directly.
    /// Otherwise, it is decrypted via KMS and stored for future reuse.
    pub fn decrypt_master_key(&self, m: &EncryptionMeta) -> Result<Arc<MasterKey>> {
        let master_key = m.master_key.clone().unwrap();
        self.master_key_cache
            .decrypt_master_key(m.keyspace_id, &master_key)
    }
}

struct MasterKeyCache {
    // Tokio runtime for handling KMS operations (master key decryption).
    runtime: Arc<tokio::runtime::Runtime>,

    // ciphertext -> decrypted master key
    cache: DashMap<Vec<u8>, Arc<std::sync::Mutex<Option<Arc<MasterKey>>>>>,
}

impl MasterKeyCache {
    fn new(runtime: Arc<tokio::runtime::Runtime>) -> Self {
        Self {
            runtime,
            cache: DashMap::new(),
        }
    }

    fn decrypt_master_key(
        &self,
        keyspace_id: u32,
        master_key: &kvenginepb::MasterKey,
    ) -> Result<Arc<MasterKey>> {
        let ciphertext = master_key.ciphertext.clone();

        // Insert a shared mutex-protected slot for this master key if it
        // doesn't exist. The mutex is for avoiding duplicate calls to KMS.
        let entry = self
            .cache
            .entry(ciphertext)
            .or_insert_with(|| Arc::new(Mutex::new(None)))
            .clone();

        let mut guard = entry.lock().unwrap();
        if let Some(master_key) = &*guard {
            return Ok(master_key.clone());
        }

        let master_key_config = MasterKeyConfig {
            key_id: master_key.cmek_id.clone(),
            vendor: master_key.vendor.clone(),
            region: master_key.region.clone(),
            endpoint: master_key.endpoint.clone(),
            cipher_text: base64::encode(&master_key.ciphertext),
        };
        let decrypt_start = Instant::now_coarse();
        let fut = master_key_config.decrypt(false /* is_legacy */);
        let master_key = if tokio::runtime::Handle::try_current().is_ok() {
            // Inside a Tokio runtime, calling `block_on` directly would stall
            // the scheduler. Use `block_in_place` instead.
            tokio::task::block_in_place(|| self.runtime.block_on(fut))
        } else {
            self.runtime.block_on(fut)
        }?;
        let elapsed = decrypt_start.saturating_elapsed();
        info!(
            "[CMEK] decrypted master key";
            "keyspace_id" => keyspace_id,
            "elapsed_us" => elapsed.as_micros() as u64,
            "cmek_id" => master_key_config.key_id,
            "vendor" => master_key_config.vendor,
            "region" => master_key_config.region,
            "endpoint" => master_key_config.endpoint,
        );
        let arc_key = Arc::new(master_key);
        *guard = Some(arc_key.clone());
        Ok(arc_key)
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
    fn test_test_kms_wrong_key_id_fails() {
        let runtime = new_test_runtime();
        let mut src = MasterKeyConfig::default();
        src.vendor = "test".to_owned();
        src.key_id = "k1".to_owned();

        let (master_key, encrypted_key) = runtime.block_on(src.generate_new_master_key()).unwrap();
        src.cipher_text = base64::encode(encrypted_key.to_vec());

        let mut wrong = src.clone();
        wrong.key_id = "k2".to_owned();
        let err = match runtime.block_on(wrong.decrypt(false /* is_legacy */)) {
            Ok(_) => panic!("expected WrongMasterKey"),
            Err(err) => err,
        };
        match err {
            EncryptionKeyError::Cloud(cloud::Error::KmsError(KmsError::WrongMasterKey(_))) => {}
            other => panic!("expected WrongMasterKey, got {:?}", other),
        }

        // Sanity: correct key_id should still succeed.
        let decoded = runtime
            .block_on(src.decrypt(false /* is_legacy */))
            .unwrap();
        assert_eq!(master_key.export(), decoded.export());
    }

    #[test]
    fn test_test_kms_reencrypt_changes_ciphertext_and_preserves_plaintext() {
        let runtime = new_test_runtime();
        let mut src = MasterKeyConfig::default();
        src.vendor = "test".to_owned();
        src.key_id = "k1".to_owned();

        let (master_key, encrypted_key) = runtime.block_on(src.generate_new_master_key()).unwrap();
        let old_cipher = encrypted_key.to_vec();
        src.cipher_text = base64::encode(&old_cipher);

        let mut dst = MasterKeyConfig::default();
        dst.vendor = "test".to_owned();
        dst.key_id = "k2".to_owned();

        let new_cipher = runtime.block_on(src.reencrypt_to(&dst)).unwrap();
        assert_ne!(new_cipher.to_vec(), old_cipher);

        dst.cipher_text = base64::encode(new_cipher.to_vec());
        let decoded = runtime
            .block_on(dst.decrypt(false /* is_legacy */))
            .unwrap();
        assert_eq!(master_key.export(), decoded.export());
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
        let k =
            current_data_key_from_encryption_meta_bytes(mgr.clone(), &m.write_to_bytes().unwrap())
                .expect("failed to get current key");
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
    fn test_prefetch_master_key_only_no_meta_pollution() {
        let mut config = MasterKeyConfig::default();
        config.vendor = "test".to_owned();
        let rt = new_test_runtime();
        let (_master_key, master_key_ciphertext) =
            rt.block_on(config.generate_new_master_key()).unwrap();

        let keyspace_id = 42;
        let mut meta = kvenginepb::EncryptionMeta::default();
        meta.set_keyspace_id(keyspace_id);
        meta.mut_current().file_id = 123;
        meta.mut_current().data_key_id = 7;

        let mut mk = kvenginepb::MasterKey::default();
        mk.vendor = config.vendor.clone();
        mk.ciphertext = master_key_ciphertext.to_vec();
        meta.set_master_key(mk);

        let mgr = EncryptionKeyManager::new();
        mgr.mark_keyspace_as_unencrypted(keyspace_id);

        let prefetched = mgr
            .decrypt_master_key_only(keyspace_id, meta.get_master_key())
            .expect("prefetch master key should succeed");

        // Prefetch should not register keyspace meta nor flip unencrypted state.
        assert!(mgr.unencrypted_keyspaces.contains(&keyspace_id));
        assert!(mgr.keyspace_to_encryption_entry.get(&keyspace_id).is_none());

        // If later the keyspace meta gets registered, it should reuse the cached
        // master key.
        let decrypted = mgr
            .get_or_decrypt_master_key(&meta)
            .expect("decrypt should succeed");
        assert!(Arc::ptr_eq(&prefetched, &decrypted));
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
}
