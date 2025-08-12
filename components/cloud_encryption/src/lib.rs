// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    backtrace::Backtrace,
    error::Error,
    io,
    ops::Deref,
    sync::{Arc, Mutex, OnceLock},
};

use bytes::{Buf, BufMut};
use cloud::KmsProvider;
use dashmap::DashMap;
use derive_more::Deref;
use hmac::{Hmac, Mac, NewMac};
use kvenginepb::EncryptionMeta;
use openssl::{
    symm,
    symm::{Cipher, Crypter, Mode},
};
use rand::RngCore;
use serde_derive::{Deserialize, Serialize};
use tikv_util::info;

type Hmac256 = Hmac<sha2::Sha256>;
use kvproto::encryptionpb::MasterKeyKms;

const KEY_TYPE_ENCRYPTED_BY_MASTER_AES_256_CTR_V1: u8 = 1;
const KEY_EXPORTED_SIZE_V1: usize = 1 + 4 + 64;
const ENCRYPTION_DATA_FORMAT_V1: u8 = 0;

const KEY_TYPE_ENCRYPTED_BY_MASTER_AES_256_CTR_V2: u8 = 2;
const KEY_EXPORTED_SIZE_V2: usize = 1 + 32;
const ENCRYPTION_DATA_FORMAT_V2: u8 = 1;

#[derive(Clone, Default, Debug, Serialize, Deserialize)]
pub struct KeyspaceEncryptionConfig {
    pub enabled: bool,
    pub cmek_id: Option<String>,
    pub vendor: Option<String>,
    pub region: Option<String>,
    pub endpoint: Option<String>,
}

use twox_hash::XxHash64;

fn hash_to_3bytes(data: &[u8]) -> [u8; 3] {
    let mut hasher = XxHash64::with_seed(0);
    hasher.write(data);
    let h = hasher.finish();
    let truncated = (h & 0x00FF_FFFF) as u32;
    [
        ((truncated >> 16) & 0xFF) as u8,
        ((truncated >> 8) & 0xFF) as u8,
        (truncated & 0xFF) as u8,
    ]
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
    // old API, old EncryptionKey data format, 64 bytes
    pub fn new(cipher_text: Vec<u8>, plain_text: Vec<u8>, current_ver: u32) -> Self {
        assert!(current_ver == 0);
        let plain_text = EncryptionKeyCore::transform_old_encryption_key(&plain_text, 0);
        Self {
            core: Arc::new(EncryptionKeyCore {
                keyspace_id: 0,
                key_id: [0, 0, 0], // unspecified
                key_type: KEY_TYPE_ENCRYPTED_BY_MASTER_AES_256_CTR_V1,
                cipher_text,
                plain_text, // will be used for actual work.
            }),
        }
    }

    // new API, new EncryptionKey data format, 32 bytes
    pub fn new_data_key(cipher_text: Vec<u8>, plain_text: Vec<u8>) -> Self {
        let key_id = hash_to_3bytes(cipher_text.as_ref());
        Self {
            core: Arc::new(EncryptionKeyCore {
                keyspace_id: 0,
                key_id,
                key_type: KEY_TYPE_ENCRYPTED_BY_MASTER_AES_256_CTR_V2,
                cipher_text,
                plain_text,
            }),
        }
    }

    // Unified API.
    pub fn new_with_type(cipher_text: Vec<u8>, plain_text: Vec<u8>, key_type: u8) -> Self {
        match key_type {
            KEY_TYPE_ENCRYPTED_BY_MASTER_AES_256_CTR_V1 => Self::new(cipher_text, plain_text, 0),
            KEY_TYPE_ENCRYPTED_BY_MASTER_AES_256_CTR_V2 => {
                Self::new_data_key(cipher_text, plain_text)
            }
            _ => unimplemented!(),
        }
    }

    pub fn set_keyspace_id(&self, keyspace_id: u32) -> Self {
        let core = Arc::new(self.core.set_keyspace_id(keyspace_id));
        EncryptionKey { core }
    }
}

impl Deref for EncryptionKey {
    type Target = EncryptionKeyCore;
    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

pub struct EncryptionKeyCore {
    pub key_type: u8,
    pub key_id: [u8; 3], // three bytes
    pub keyspace_id: u32,
    pub cipher_text: Vec<u8>, // old -> 64 bytes, new -> 32 bytes
    pub plain_text: Vec<u8>,  // old -> 64 bytes, new -> 32 bytes
}

impl EncryptionKeyCore {
    pub fn encrypt(&self, data: &[u8], iv_high: u64, iv_low: u32, buf: &mut Vec<u8>) {
        info!(
            "[CMEK][keyspace={}][id={}] encrypting data",
            self.keyspace_id,
            self.get_key_id()
        );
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
        info!(
            "[CMEK][keyspace={}][id={}] decrypting data",
            self.keyspace_id,
            self.get_key_id()
        );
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
            KEY_TYPE_ENCRYPTED_BY_MASTER_AES_256_CTR_V1 => {
                let mut data = Vec::with_capacity(KEY_EXPORTED_SIZE_V1);
                let current_ver: u32 = 0;
                data.push(KEY_TYPE_ENCRYPTED_BY_MASTER_AES_256_CTR_V1);
                data.extend_from_slice(&current_ver.to_be_bytes());
                data.extend_from_slice(&self.cipher_text);
                data
            }
            KEY_TYPE_ENCRYPTED_BY_MASTER_AES_256_CTR_V2 => {
                let mut data = Vec::with_capacity(KEY_EXPORTED_SIZE_V2);
                data.push(KEY_TYPE_ENCRYPTED_BY_MASTER_AES_256_CTR_V2);
                data.extend_from_slice(&self.cipher_text);
                data
            }
            _ => unimplemented!(),
        }
    }

    fn transform_old_encryption_key(plain_text: &[u8], key_version: u32) -> Vec<u8> {
        let mut hmac = Hmac256::new_varkey(plain_text).unwrap();
        hmac.update(&key_version.to_be_bytes());
        hmac.finalize().into_bytes().to_vec()
    }

    pub fn get_key_id(&self) -> u32 {
        (self.key_id[0] as u32) << 16 | (self.key_id[1] as u32) << 8 | (self.key_id[2] as u32)
    }

    pub fn set_keyspace_id(&self, keyspace_id: u32) -> Self {
        Self {
            key_type: self.key_type,
            key_id: self.key_id.clone(),
            keyspace_id,
            cipher_text: self.cipher_text.clone(),
            plain_text: self.plain_text.clone(),
        }
    }

    pub fn encryption_header(&self) -> u32 {
        match self.key_type {
            KEY_TYPE_ENCRYPTED_BY_MASTER_AES_256_CTR_V1 => {
                assert!(ENCRYPTION_DATA_FORMAT_V1 == 0);
                ENCRYPTION_DATA_FORMAT_V1 as u32
            }
            KEY_TYPE_ENCRYPTED_BY_MASTER_AES_256_CTR_V2 => {
                ((ENCRYPTION_DATA_FORMAT_V2 as u32) << 24) | self.get_key_id()
            }
            _ => unimplemented!(),
        }
    }

    pub fn encryption_block_size(&self) -> usize {
        Cipher::aes_256_ctr().block_size()
    }
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug, Default)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct MasterKeyConfig {
    pub key_id: String,
    pub cipher_text: String,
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

    fn env_or_default(name: &str, val: &mut String) {
        if let Ok(v) = std::env::var(name) {
            *val = v;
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
#[derive(Deref)]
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
            .field(&self.0)
            .finish()
    }
}

pub struct MasterKeyCore {
    master_key: Vec<u8>,
}

impl MasterKeyCore {
    // TODO: generate data key instead
    pub fn generate_encryption_key(&self) -> EncryptionKey {
        let mut rng = rand::thread_rng();
        let mut plain_text = vec![0u8; 32];
        rng.fill_bytes(&mut plain_text[..]);

        // TODO: support aes_256_gcm
        let cipher_text =
            symm::encrypt(Cipher::aes_256_ctr(), &self.master_key, None, &plain_text).unwrap();
        EncryptionKey::new_with_type(
            cipher_text,
            plain_text,
            KEY_TYPE_ENCRYPTED_BY_MASTER_AES_256_CTR_V2,
        )
    }

    // TODO: generate data key instead
    pub fn decrypt_encryption_key(&self, mut exported: &[u8]) -> Result<EncryptionKey, String> {
        if exported.len() == 0 {
            return Err(format!("invalid exported key len {}", exported.len()));
        }
        let key_type = exported.get_u8();
        match key_type {
            KEY_TYPE_ENCRYPTED_BY_MASTER_AES_256_CTR_V1 => {
                let key_ver = exported.get_u32();
                let cipher_text = exported.to_vec();
                let plain_text =
                    symm::decrypt(Cipher::aes_256_ctr(), &self.master_key, None, &cipher_text)
                        .unwrap();
                Ok(EncryptionKey::new(cipher_text, plain_text, key_ver))
            }
            KEY_TYPE_ENCRYPTED_BY_MASTER_AES_256_CTR_V2 => {
                let cipher_text = exported.to_vec();
                let plain_text =
                    symm::decrypt(Cipher::aes_256_ctr(), &self.master_key, None, &cipher_text)
                        .unwrap();
                Ok(EncryptionKey::new_with_type(
                    cipher_text,
                    plain_text,
                    KEY_TYPE_ENCRYPTED_BY_MASTER_AES_256_CTR_V2,
                ))
            }
            _ => Err(format!("invalid exported key type {}", exported[0])),
        }
    }

    pub fn export(&self) -> ExportedMasterKey {
        ExportedMasterKey::new(self.master_key.clone())
    }
}

use aes_gcm::{
    aead::{Aead, KeyInit},
    Aes256Gcm, Key, Nonce,
};
const TEST_KDF_KEY: &[u8; 32] = b"01234567012345670123456701234567"; // 32 bytes
const TEST_NONCE: &[u8; 12] = b"test-fixednc"; // 12 bytes for AES-GCM

pub struct CmekInfo {
    pub key_id: String,
    pub vendor: String,
    pub endpoint: Option<String>,
    pub region: Option<String>,
}

impl CmekInfo {
    pub async fn generate_master_key(&self) -> cloud::Result<(MasterKey, cloud::EncryptedKey)> {
        match self.vendor.as_str() {
            "aws" => {
                let mut kms_cfg = MasterKeyKms::default();
                kms_cfg.key_id = self.key_id.clone();
                kms_cfg.vendor = self.vendor.clone();
                if let Some(endpoint) = &self.endpoint {
                    kms_cfg.endpoint = endpoint.clone();
                }
                if let Some(region) = &self.region {
                    kms_cfg.region = region.clone();
                }

                let conf = cloud::kms::Config::from_proto(kms_cfg).unwrap();
                let kms = aws::AwsKms::new(conf).unwrap();
                let key_pair = kms.generate_data_key().await?;

                // Master key has been generated.
                let master_key = MasterKey::new(key_pair.plaintext.as_slice());
                let encrypted_master_key =
                    cloud::EncryptedKey::new(key_pair.encrypted.into_inner()).unwrap();

                Ok((master_key, encrypted_master_key))
            }
            "test" => {
                let mut master_key = self.key_id.as_bytes().to_vec();
                master_key.resize(32, 11);

                let cipher = Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(TEST_KDF_KEY));
                let nonce = Nonce::from_slice(TEST_NONCE);

                let ciphertext = cipher.encrypt(nonce, master_key.as_slice()).unwrap();

                let encrypted_master_key = cloud::EncryptedKey::new(ciphertext)?;
                Ok((MasterKey::new(master_key.as_slice()), encrypted_master_key))
            }
            _ => Err(cloud::Error::Other(Box::new(io::Error::new(
                io::ErrorKind::Other,
                format!("unsupported vendor: {}", self.vendor),
            )))),
        }
    }

    pub async fn decrypt_master_key(
        &self,
        encrypted_master_key: &cloud::EncryptedKey,
    ) -> cloud::Result<MasterKey> {
        match self.vendor.as_str() {
            "aws" => {
                let mut kms_cfg = MasterKeyKms::default();
                kms_cfg.key_id = self.key_id.clone();
                kms_cfg.vendor = self.vendor.clone();
                if let Some(endpoint) = &self.endpoint {
                    kms_cfg.endpoint = endpoint.clone();
                }
                if let Some(region) = &self.region {
                    kms_cfg.region = region.clone();
                }

                let conf = cloud::kms::Config::from_proto(kms_cfg).unwrap();
                let kms = aws::AwsKms::new(conf).unwrap();
                let master_key = kms.decrypt_data_key(encrypted_master_key).await?;
                Ok(MasterKey::new(master_key.as_slice()))
            }
            "test" => {
                let cipher = Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(TEST_KDF_KEY));
                let nonce = Nonce::from_slice(TEST_NONCE);
                let plaintext = cipher
                    .decrypt(nonce, encrypted_master_key.as_slice())
                    .unwrap();
                Ok(MasterKey::new(&plaintext))
            }
            _ => Err(cloud::Error::Other(Box::new(io::Error::new(
                io::ErrorKind::Other,
                format!("unsupported vendor: {}", self.vendor),
            )))),
        }
    }
}

use std::{
    collections::HashMap,
    hash::{DefaultHasher, Hash, Hasher},
    sync::RwLock,
};

// Import the Message trait for merge_from_bytes
use protobuf::Message;
use tokio::runtime::Runtime;

fn short_backtrace() -> String {
    let bt = Backtrace::force_capture();
    bt.to_string()
        .lines()
        .filter(|l| !l.contains("std::") && !l.contains("core::") && 
            !l.contains("alloc::") && !l.contains("libunwind.rs") && !l.contains("backtrace")
            && !l.contains("EncryptionKeyManager")
        )
        .take(5) // limit to top frames
        .collect::<Vec<_>>()
        .join("\n")
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct MasterKeyCacheKey {
    cmek_id: Vec<u8>,
    encrypted_master_key: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct EncryptionKeyCacheKey {
    keyspace_id: u32,
    data_key_id: u32,
}

pub struct EncryptionKeyManager {
    runtime: Arc<tokio::runtime::Runtime>,
    encryption_metas: DashMap<u32, Arc<EncryptionMeta>>, // keyspace -> meta
    master_key_cache: DashMap<MasterKeyCacheKey, Arc<Mutex<Option<Arc<MasterKey>>>>>,
    encryption_key_cache: DashMap<EncryptionKeyCacheKey, EncryptionKey>,
    // region_current_key_cache: DashMap<u64, EncryptionKey>,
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

        Self {
            runtime,
            master_key_cache: DashMap::new(),
            encryption_metas: DashMap::new(),
            encryption_key_cache: DashMap::new(),
            // region_current_key_cache: DashMap::new(),
        }
    }

    // Read path. It's Ok to query by keyspace id and look up the shared encryption
    // meta.
    pub fn get_data_key_by_header(
        &self,
        keyspace_id: u32,
        encryption_header: u32,
    ) -> Option<EncryptionKey> {
        let encryption_format = (encryption_header >> 24) as u8;
        match encryption_format {
            ENCRYPTION_DATA_FORMAT_V1 => {
                assert!(encryption_header == 0); // V1, no key id is set
                panic!("backward compatibility not supported yet");
            }
            ENCRYPTION_DATA_FORMAT_V2 => {
                let data_key_id = encryption_header & 0x00FF_FFFF;
                self.get_data_key_for_keyspace(keyspace_id, data_key_id)
            }
            _ => unimplemented!(),
        }
    }

    // Usually for the write path. Return the current, latest data key.
    pub fn current_data_key_from_encryption_meta_bytes(
        &self,
        encryption_meta_bytes: &[u8],
    ) -> Option<EncryptionKey> {
        let mut m = kvenginepb::EncryptionMeta::default();
        m.merge_from_bytes(encryption_meta_bytes).unwrap();
        let data_key = self.get_data_key_from_meta(m.get_current().data_key_id, &m);

        // Update the keyspace-shared encryption meta if necessary. The shared
        // encryption meta is for the read path.
        let entry = self.encryption_metas.entry(m.keyspace_id);
        match entry {
            dashmap::mapref::entry::Entry::Occupied(mut occ) => {
                let existing = occ.get();
                let existing_file_id = existing.current.as_ref().map(|e| e.file_id).unwrap_or(0);
                let new_file_id = m.current.as_ref().map(|e| e.file_id).unwrap_or(0);
                if new_file_id > existing_file_id {
                    occ.insert(Arc::new(m.clone()));
                }
            }
            dashmap::mapref::entry::Entry::Vacant(vac) => {
                vac.insert(Arc::new(m.clone()));
            }
        }
        data_key
    }

    // Could be used by TiFlash FFI.
    pub fn encryption_meta_by_keyspace(&self, keyspace_id: u32) -> Option<Arc<EncryptionMeta>> {
        self.encryption_metas
            .get(&keyspace_id)
            .map(|v| v.value().clone())
    }

    // pub fn register_region_encryption_meta(&self, region_id: u64,
    // encryption_meta_bytes: &[u8]) {     let mut m =
    // kvenginepb::EncryptionMeta::default();
    //     m.merge_from_bytes(encryption_meta_bytes).unwrap();

    //     let current_key =
    // self.get_data_key_from_meta(m.get_current().data_key_id, &m).unwrap();
    //     self.region_current_key_cache.insert(region_id, current_key);

    //     // Update the shared keyspace meta if necessary.
    //     let entry = self.encryption_metas.entry(m.keyspace_id);
    //     match entry {
    //         dashmap::mapref::entry::Entry::Occupied(mut occ) => {
    //             let existing = occ.get();
    //             let existing_file_id = existing.current.as_ref().map(|e|
    // e.file_id).unwrap_or(0);             let new_file_id =
    // m.current.as_ref().map(|e| e.file_id).unwrap_or(0);             if
    // new_file_id > existing_file_id {
    // occ.insert(Arc::new(m.clone()));             }
    //         }
    //         dashmap::mapref::entry::Entry::Vacant(vac) => {
    //             vac.insert(Arc::new(m.clone()));
    //         }
    //     }
    // }

    // pub fn get_current_key_for_region(&self, region_id: u64) ->
    // Option<EncryptionKey> {     self.region_current_key_cache.get(&
    // region_id).map(|v| v.value().clone()) }

    fn get_data_key_for_keyspace(
        &self,
        keyspace_id: u32,
        data_key_id: u32,
    ) -> Option<EncryptionKey> {
        let bt = short_backtrace();
        info!(
            "[CMEK][keyspace={}][id={}] get_data_key_for_keyspace, bt: {}",
            keyspace_id, data_key_id, bt
        );

        let m = self.encryption_metas.get(&keyspace_id).unwrap(); // force existence for now
        let m = m.value();
        self.get_data_key_from_meta(data_key_id, m)
    }

    fn get_data_key_from_meta(
        &self,
        data_key_id: u32,
        m: &EncryptionMeta,
    ) -> Option<EncryptionKey> {
        let keyspace_id = m.keyspace_id;

        // Look up encryption_key_cache
        let cache_key = EncryptionKeyCacheKey {
            keyspace_id,
            data_key_id,
        };
        if let Some(key) = self.encryption_key_cache.get(&cache_key) {
            return Some(key.value().clone());
        }

        // Find the corresponding data key
        let data_key = match m.data_keys.get(&data_key_id) {
            Some(k) => k,
            None => panic!(
                "{}",
                format!(
                    "data key id {} can't be found, data key map: {:#?}",
                    data_key_id, m.data_keys
                )
            ),
        };
        let master_key = self.get_or_decrypt_master_key(&m).unwrap();
        master_key
            .decrypt_encryption_key(&data_key.ciphertext)
            .ok()
            .map(|key| {
                let key = key.set_keyspace_id(m.keyspace_id);
                self.encryption_key_cache.insert(cache_key, key.clone());
                key
            })
    }

    pub fn get_or_decrypt_master_key(&self, m: &EncryptionMeta) -> Result<Arc<MasterKey>, String> {
        let master_key = m.master_key.clone().unwrap();
        let cache_key = MasterKeyCacheKey {
            cmek_id: master_key.cmek_id.clone().into_bytes(),
            encrypted_master_key: master_key.ciphertext.clone(),
        };

        let entry = self
            .master_key_cache
            .entry(cache_key)
            .or_insert_with(|| Arc::new(Mutex::new(None)))
            .clone();

        let mut guard = entry.lock().unwrap();
        if let Some(master_key) = &*guard {
            return Ok(master_key.clone());
        }

        let bt = short_backtrace();
        // info!("[CMEK] master key cache miss for keyspace {}, {}", m.keyspace_id, bt);
        let cmek = CmekInfo {
            key_id: master_key.cmek_id.clone(),
            vendor: master_key.vendor.clone(),
            region: if master_key.region.is_empty() {
                None
            } else {
                Some(master_key.region)
            },
            endpoint: if master_key.endpoint.is_empty() {
                None
            } else {
                Some(master_key.endpoint)
            },
        };
        let encrypted_master_key = cloud::EncryptedKey::new(master_key.ciphertext.clone()).unwrap();
        let master_key = self
            .runtime
            .block_on(cmek.decrypt_master_key(&encrypted_master_key))
            .map_err(|e| format!("failed to decrypt master key: {}", e))?;
        let arc_key = Arc::new(master_key);
        *guard = Some(arc_key.clone());
        Ok(arc_key)
    }
}

#[cfg(test)]
mod tests {
    use rand::Rng;

    use super::*;

    #[test]
    fn test_encryption() {
        let master_key_plain_text = rand::thread_rng().gen::<[u8; 32]>().to_vec();
        let master_key = MasterKey::new(&master_key_plain_text);
        let encryption_key = master_key.generate_encryption_key();
        let mut encrypted = vec![];
        encryption_key.encrypt(b"hello", 123, 12, &mut encrypted);
        let mut origin = vec![];
        encryption_key.decrypt(&encrypted, 123, 12, 0, &mut origin);

        let encryption_key_v2 = encryption_key.set_version(2);
        let mut encrypted_v2 = vec![];
        encryption_key_v2.encrypt(b"hello", 123, 12, &mut encrypted_v2);
        let mut origin = vec![];
        encryption_key_v2.decrypt(&encrypted, 123, 12, 0, &mut origin);
        assert_eq!(origin, b"hello");
        origin.truncate(0);
        encryption_key.decrypt(&encrypted_v2, 123, 12, 2, &mut origin);
        assert_eq!(origin, b"hello");
    }
}
