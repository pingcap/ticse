// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.

use std::fmt::Debug;

use api_version::{api_v2::KeyspaceId, KvFormat};
use log_wrappers::hex;

use crate::{error::StorageError, storage::OwnedKvPair};

pub struct RefKvPair {
    key: Vec<u8>,
    value: Vec<u8>,
    keyspace: Option<KeyspaceId>,
    offset: usize,
}

impl RefKvPair {
    pub fn from_kv_pair<F: KvFormat>((k, v): OwnedKvPair) -> Result<Self, StorageError> {
        let (keyspace, user_key) =
            F::strip_keyspace(&k).map_err(|e| StorageError(anyhow::Error::new(e)))?;
        let offset = k.len() - user_key.len();

        Ok(RefKvPair {
            key: k,
            value: v,
            keyspace,
            offset,
        })
    }

    pub fn key(&self) -> &[u8] {
        &self.key[self.offset..]
    }

    pub fn value(&self) -> &[u8] {
        &self.value
    }

    pub fn kv(&self) -> (&[u8], &[u8]) {
        (self.key(), self.value())
    }

    pub fn keyspace(&self) -> Option<KeyspaceId> {
        self.keyspace
    }
}

impl PartialEq for RefKvPair {
    fn eq(&self, other: &RefKvPair) -> bool {
        self.kv() == other.kv()
    }
}

impl PartialEq<OwnedKvPair> for RefKvPair {
    fn eq(&self, other: &OwnedKvPair) -> bool {
        self.kv() == (&other.0, &other.1)
    }
}

impl Debug for RefKvPair {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IndexedKvPair")
            .field("key", &hex::hex_encode_upper(self.key()))
            .field("value", &hex::hex_encode_upper(self.value()))
            .field("keyspace", &self.keyspace)
            .finish()
    }
}
