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
use openssl::{
    symm,
    symm::{Cipher, Crypter, Mode},
};
use rand::RngCore;
use serde_derive::{Deserialize, Serialize};
use tikv_util::info;

type Hmac256 = Hmac<sha2::Sha256>;
use kvproto::encryptionpb::MasterKeyKms;

const KEY_TYPE_ENCRYPTED_BY_MASTER_AES_256_CTR: u8 = 1;
const KEY_EXPORTED_SIZE: usize = 1 + 4 + 64;

#[derive(Clone, Default, Debug, Serialize, Deserialize)]
pub struct KeyspaceEncryptionConfig {
    pub enabled: bool,
    pub cmek_id: Option<String>,
    pub vendor: Option<String>,
    pub region: Option<String>,
    pub endpoint: Option<String>,
}

// pub struct DataKey {
//     pub core: Arc<DataKeyCore>,
// }

// impl std::fmt::Debug for DataKey {
//     fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
//         f.debug_struct("data_key")
//             .field(
//                 "export",
//                 &self.export().iter().fold(String::new(), |mut acc, byte| {
//                     acc.push_str(format!("{:02X}", byte).as_str());
//                     acc
//                 }),
//             )
//             .finish()
//     }
// }

// pub struct DataKeyCore {
//     pub cipher_text: Vec<u8>,
//     pub plain_text: Vec<u8>,
// }

// impl DataKey {
//     pub fn new(cipher_text: Vec<u8>, plain_text: Vec<u8>) -> Self {
//         Self {
//             core: Arc::new(DataKeyCore {
//                 cipher_text,
//                 plain_text,
//             }),
//         }
//     }
// }

// impl Deref for DataKey {
//     type Target = DataKeyCore;
//     fn deref(&self) -> &Self::Target {
//         &self.core
//     }
// }

// impl DataKeyCore {
//     pub fn encrypt(&self, data: &[u8], iv_high: u64, iv_low: u32, buf: &mut
// Vec<u8>) {         let mut iv = [0u8; 16];
//         iv[0..8].copy_from_slice(&iv_high.to_be_bytes());
//         iv[8..12].copy_from_slice(&iv_low.to_be_bytes());
//         let cipher = Cipher::aes_256_ctr();
//         let mut crypter =
//             Crypter::new(cipher, Mode::Encrypt, &self.plain_text,
// Some(&iv)).unwrap();         let origin_len = buf.len();
//         let additional_len = data.len() + cipher.block_size();
//         buf.resize(origin_len + additional_len, 0);
//         let dst = &mut buf[origin_len..];
//         let count = crypter.update(data, dst).unwrap();
//         let rest = crypter.finalize(&mut dst[count..]).unwrap();
//         buf.truncate(origin_len + count + rest);
//     }

//     pub fn decrypt(
//         &self,
//         ciphertext: &[u8],
//         iv_high: u64,
//         iv_low: u32,
//         buf: &mut Vec<u8>,
//     ) {
//         let mut iv = [0u8; 16];
//         iv[0..8].copy_from_slice(&iv_high.to_be_bytes());
//         iv[8..12].copy_from_slice(&iv_low.to_be_bytes());
//         let cipher = Cipher::aes_256_ctr();
//         let mut crypter = Crypter::new(cipher, Mode::Decrypt,
// &self.plain_text, Some(&iv)).unwrap();         let origin_len = buf.len();
//         let additional_len = ciphertext.len() + cipher.block_size();
//         buf.resize(origin_len + additional_len, 0);
//         let dst = &mut buf[origin_len..];
//         let count = crypter.update(ciphertext, dst).unwrap();
//         let rest = crypter.finalize(&mut dst[count..]).unwrap();
//         buf.truncate(origin_len + count + rest);
//     }

//     pub fn export(&self) -> Vec<u8> {
//         let mut data = Vec::with_capacity(KEY_EXPORTED_SIZE);
//         data.extend_from_slice(&self.cipher_text);
//         data
//     }

//     pub fn encryption_block_size(&self) -> usize {
//         Cipher::aes_256_ctr().block_size()
//     }
// }

// TODO: use `DataKey` instead.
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
    pub fn new(cipher_text: Vec<u8>, plain_text: Vec<u8>, current_ver: u32) -> Self {
        let current_key = EncryptionKeyCore::new_current_key(&plain_text, current_ver);
        Self {
            core: Arc::new(EncryptionKeyCore {
                plain_text,
                cipher_text,
                current_ver,
                current_key,
            }),
        }
    }

    pub fn set_version(&self, key_ver: u32) -> Self {
        let core = Arc::new(self.core.set_version(key_ver));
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
    pub cipher_text: Vec<u8>,
    pub plain_text: Vec<u8>,
    pub current_key: Vec<u8>,
    pub current_ver: u32,
}

impl EncryptionKeyCore {
    pub fn encrypt(&self, data: &[u8], iv_high: u64, iv_low: u32, buf: &mut Vec<u8>) {
        let mut iv = [0u8; 16];
        iv[0..8].copy_from_slice(&iv_high.to_be_bytes());
        iv[8..12].copy_from_slice(&iv_low.to_be_bytes());
        let cipher = Cipher::aes_256_ctr();
        let mut crypter =
            Crypter::new(cipher, Mode::Encrypt, &self.current_key, Some(&iv)).unwrap();
        let origin_len = buf.len();
        let additional_len = data.len() + cipher.block_size();
        buf.resize(origin_len + additional_len, 0);
        let dst = &mut buf[origin_len..];
        let count = crypter.update(data, dst).unwrap();
        let rest = crypter.finalize(&mut dst[count..]).unwrap();
        buf.truncate(origin_len + count + rest);
    }

    pub fn decrypt(
        &self,
        ciphertext: &[u8],
        iv_high: u64,
        iv_low: u32,
        key_ver: u32,
        buf: &mut Vec<u8>,
    ) {
        let mut iv = [0u8; 16];
        iv[0..8].copy_from_slice(&iv_high.to_be_bytes());
        iv[8..12].copy_from_slice(&iv_low.to_be_bytes());
        let mut versioned_key_buf = [0u8; 32];
        let versioned_key = if self.current_ver != key_ver {
            let mut hmac = Hmac256::new_varkey(&self.plain_text).unwrap();
            hmac.update(&key_ver.to_be_bytes());
            versioned_key_buf[..].copy_from_slice(hmac.finalize().into_bytes().as_slice());
            &versioned_key_buf[..]
        } else {
            &self.current_key
        };
        let cipher = Cipher::aes_256_ctr();
        let mut crypter = Crypter::new(cipher, Mode::Decrypt, versioned_key, Some(&iv)).unwrap();
        let origin_len = buf.len();
        let additional_len = ciphertext.len() + cipher.block_size();
        buf.resize(origin_len + additional_len, 0);
        let dst = &mut buf[origin_len..];
        let count = crypter.update(ciphertext, dst).unwrap();
        let rest = crypter.finalize(&mut dst[count..]).unwrap();
        buf.truncate(origin_len + count + rest);
    }

    pub fn set_version(&self, key_ver: u32) -> Self {
        let current_key = Self::new_current_key(&self.plain_text, key_ver);
        Self {
            plain_text: self.plain_text.clone(),
            cipher_text: self.cipher_text.clone(),
            current_ver: key_ver,
            current_key,
        }
    }

    pub fn export(&self) -> Vec<u8> {
        let mut data = Vec::with_capacity(KEY_EXPORTED_SIZE);
        data.push(KEY_TYPE_ENCRYPTED_BY_MASTER_AES_256_CTR);
        data.extend_from_slice(&self.current_ver.to_be_bytes());
        data.extend_from_slice(&self.cipher_text);
        data
    }

    fn new_current_key(plain_text: &[u8], key_version: u32) -> Vec<u8> {
        let mut hmac = Hmac256::new_varkey(plain_text).unwrap();
        hmac.update(&key_version.to_be_bytes());
        hmac.finalize().into_bytes().to_vec()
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
        let mut plain_text = vec![0u8; 64];
        rng.fill_bytes(&mut plain_text[..]);

        // TODO: support aes_256_gcm
        let cipher_text =
            symm::encrypt(Cipher::aes_256_ctr(), &self.master_key, None, &plain_text).unwrap();
        EncryptionKey::new(cipher_text, plain_text, 0)
    }

    // TODO: generate data key instead
    pub fn decrypt_encryption_key(&self, mut exported: &[u8]) -> Result<EncryptionKey, String> {
        if exported.len() != KEY_EXPORTED_SIZE {
            return Err(format!("invalid exported key len {}", exported.len()));
        }
        let key_type = exported.get_u8();
        if key_type != KEY_TYPE_ENCRYPTED_BY_MASTER_AES_256_CTR {
            return Err(format!("invalid exported key type {}", exported[0]));
        }
        let key_ver = exported.get_u32();
        let cipher_text = exported.to_vec();
        let plain_text =
            symm::decrypt(Cipher::aes_256_ctr(), &self.master_key, None, &cipher_text).unwrap();
        Ok(EncryptionKey::new(cipher_text, plain_text, key_ver))
    }

    pub fn export(&self) -> ExportedMasterKey {
        ExportedMasterKey::new(self.master_key.clone())
    }
}

const MAGIC_VERSION: u64 = 0xC5E4_D3B2_9A78_1357;
pub struct EncodedDataKey {
    pub keyspace_id: u32,
    pub file_id: u64,
    pub kms_vendor: String,
    pub kms_region: Option<String>,
    pub kms_endpoint: Option<String>,
    pub cmek_id: String,
    pub encrypted_master_key: Vec<u8>,
    pub encrypted_data_key: Vec<u8>,
}

impl EncodedDataKey {
    pub fn encode(&self) -> Vec<u8> {
        let mut buf = vec![];
        buf.put_u64(MAGIC_VERSION);
        buf.put_u32(self.keyspace_id);
        buf.put_u64(self.file_id);
        put_string_opt(&mut buf, Some(&self.kms_vendor));
        put_string_opt(&mut buf, self.kms_region.as_deref());
        put_string_opt(&mut buf, self.kms_endpoint.as_deref());
        put_string_opt(&mut buf, Some(&self.cmek_id));

        buf.put_u32(self.encrypted_master_key.len() as u32);
        buf.extend_from_slice(&self.encrypted_master_key);

        buf.put_u32(self.encrypted_data_key.len() as u32);
        buf.extend_from_slice(&self.encrypted_data_key);

        buf
    }

    pub fn decode(data: &[u8]) -> Result<Self, String> {
        let mut buf = data;
        let magic_version = buf.get_u64();
        if magic_version != MAGIC_VERSION {
            return Err(format!("invalid magic version {}", magic_version));
        }
        let keyspace_id = buf.get_u32();
        let file_id = buf.get_u64();
        let kms_vendor =
            get_string_opt(&mut buf).ok_or_else(|| "missing kms_vendor".to_string())?; // required
        let kms_region = get_string_opt(&mut buf);
        let kms_endpoint = get_string_opt(&mut buf);
        let cmek_id = get_string_opt(&mut buf).ok_or_else(|| "missing cmek_id".to_string())?; // required

        let master_key_len = buf.get_u32() as usize;
        let encrypted_master_key = buf[..master_key_len].to_vec();
        buf = &buf[master_key_len..];

        let data_key_len = buf.get_u32() as usize;
        let encrypted_data_key = buf[..data_key_len].to_vec();

        Ok(Self {
            keyspace_id,
            file_id,
            kms_vendor,
            kms_region,
            kms_endpoint,
            cmek_id,
            encrypted_master_key,
            encrypted_data_key,
        })
    }
}

fn put_string_opt(buf: &mut Vec<u8>, s: Option<&str>) {
    match s {
        Some(val) => {
            buf.put_u8(1); // presence flag
            buf.put_u32(val.len() as u32);
            buf.extend_from_slice(val.as_bytes());
        }
        None => buf.put_u8(0),
    }
}

fn get_string_opt(buf: &mut &[u8]) -> Option<String> {
    let present = buf.get_u8();
    if present == 0 {
        None
    } else {
        let len = buf.get_u32() as usize;
        let s = std::str::from_utf8(&buf[..len]).ok()?.to_string();
        *buf = &buf[len..];
        Some(s)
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

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct MasterKeyCacheKey {
    cmek_id: Vec<u8>,
    encrypted_master_key: Vec<u8>,
}

fn short_backtrace() -> String {
    let bt = Backtrace::force_capture();
    bt.to_string()
        .lines()
        .filter(|l| !l.contains("std::") && !l.contains("core::") && !l.contains("alloc::") && !l.contains("libunwind.rs") && !l.contains("backtrace"))
        .take(20) // limit to top frames
        .collect::<Vec<_>>()
        .join("\n")
}

pub struct EncryptionKeyManager {
    master_key_cache: DashMap<MasterKeyCacheKey, Arc<Mutex<Option<Arc<MasterKey>>>>>,
}

impl EncryptionKeyManager {
    pub fn new() -> Self {
        Self {
            master_key_cache: DashMap::new(),
        }
    }

    pub fn current_data_key_from_encryption_meta_bytes(
        &self,
        encryption_meta_bytes: &[u8],
        rt: &Runtime,
    ) -> Option<EncryptionKey> {
        let mut m = kvenginepb::EncryptionMeta::default();
        m.merge_from_bytes(encryption_meta_bytes).unwrap();

        let master_key = m.master_key.unwrap();
        let epoch = m.current.unwrap();
        let data_key = m.data_keys.get(&epoch.data_key_id).unwrap();
        let k = EncodedDataKey {
            keyspace_id: m.keyspace_id,
            file_id: epoch.file_id,
            kms_vendor: master_key.vendor,
            kms_region: if master_key.region.is_empty() {
                None
            } else {
                Some(master_key.region)
            },
            kms_endpoint: if master_key.endpoint.is_empty() {
                None
            } else {
                Some(master_key.endpoint)
            },
            cmek_id: master_key.cmek_id,
            encrypted_master_key: master_key.ciphertext,
            encrypted_data_key: data_key.ciphertext.clone(),
        };

        let master_key = self.get_or_decrypt_master_key(&k, rt).unwrap();
        master_key
            .decrypt_encryption_key(&k.encrypted_data_key)
            .ok()
    }

    pub fn get_or_decrypt_master_key(
        &self,
        encoded: &EncodedDataKey,
        rt: &Runtime,
    ) -> Result<Arc<MasterKey>, String> {
        let cache_key = MasterKeyCacheKey {
            cmek_id: encoded.cmek_id.clone().into_bytes(),
            encrypted_master_key: encoded.encrypted_master_key.clone(),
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
        info!("[CMEK] cache miss, {}", bt);
        let cmek = CmekInfo {
            key_id: encoded.cmek_id.clone(),
            vendor: encoded.kms_vendor.clone(),
            region: encoded.kms_region.clone(),
            endpoint: encoded.kms_endpoint.clone(),
        };
        let encrypted_master_key =
            cloud::EncryptedKey::new(encoded.encrypted_master_key.clone()).unwrap();
        let master_key = rt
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
