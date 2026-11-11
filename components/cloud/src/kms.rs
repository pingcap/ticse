// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::collections::BTreeMap;

use async_trait::async_trait;
use derive_more::Deref;
use kvproto::encryptionpb::MasterKeyKms;

use crate::error::{Error, KmsError, Result};

/// Whether a KMS region can safely be used as a DNS label in an endpoint.
pub fn is_valid_region(region: &str) -> bool {
    region.len() <= 63
        && region.split('-').all(|part| {
            !part.is_empty()
                && part
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
        })
}

#[derive(Debug, Clone)]
pub struct Location {
    pub region: String,
    pub endpoint: String,
}

#[derive(Debug, Clone)]
pub struct Config {
    pub key_id: KeyId,
    pub location: Location,
    pub vendor: String,
    pub encryption_context: BTreeMap<String, String>,
}

impl Config {
    pub fn from_proto(mk: MasterKeyKms) -> Result<Self> {
        Self::from_parts(
            mk.key_id,
            mk.region,
            mk.endpoint,
            mk.vendor,
            BTreeMap::new(),
        )
    }

    pub fn from_parts(
        key_id: String,
        region: String,
        endpoint: String,
        vendor: String,
        encryption_context: BTreeMap<String, String>,
    ) -> Result<Self> {
        Ok(Config {
            key_id: KeyId::new(key_id)?,
            location: Location { region, endpoint },
            vendor,
            encryption_context,
        })
    }
}

#[derive(PartialEq, Debug, Clone, Deref)]
pub struct KeyId(String);

// KeyID is a newtype to mark a String as an ID of a key
// This ID exists in a foreign system such as AWS
// The key id must be non-empty
impl KeyId {
    pub fn new(id: String) -> Result<KeyId> {
        if id.is_empty() {
            let msg = "KMS key id can not be empty";
            Err(Error::KmsError(KmsError::EmptyKey(msg.to_owned())))
        } else {
            Ok(KeyId(id))
        }
    }
}

// EncryptedKey is a newtype used to mark data as an encrypted key
// It requires the vec to be non-empty
#[derive(PartialEq, Clone, Debug, Deref)]
pub struct EncryptedKey(Vec<u8>);

impl EncryptedKey {
    pub fn new(key: Vec<u8>) -> Result<Self> {
        if key.is_empty() {
            Err(Error::KmsError(KmsError::EmptyKey(
                "Encrypted Key".to_owned(),
            )))
        } else {
            Ok(Self(key))
        }
    }
    pub fn into_inner(self) -> Vec<u8> {
        self.0
    }
}

// PlainKey is a newtype used to mark a vector a plaintext key.
// It requires the vec to be a valid AesGcmCrypter key.
#[derive(Deref)]
pub struct PlainKey(Vec<u8>);

impl PlainKey {
    pub fn new(key: Vec<u8>) -> Result<Self> {
        // TODO: crypter.rs in encryption performs additional validation
        Ok(Self(key))
    }
}

// Don't expose the key in a debug print
impl std::fmt::Debug for PlainKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("PlainKey")
            .field(&"REDACTED".to_string())
            .finish()
    }
}

#[derive(Debug)]
pub struct DataKeyPair {
    pub encrypted: EncryptedKey,
    pub plaintext: PlainKey,
}

#[async_trait]
pub trait KmsProvider: Sync + Send + 'static + std::fmt::Debug {
    async fn generate_data_key(&self) -> Result<DataKeyPair>;
    async fn decrypt_data_key(&self, data_key: &EncryptedKey) -> Result<Vec<u8>>;
    /// Re-encrypts existing data-key plaintext during CMEK rewrap.
    async fn encrypt_data_key(&self, plaintext: &[u8]) -> Result<EncryptedKey>;
    fn name(&self) -> &str;
}
