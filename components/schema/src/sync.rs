// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::{ops::Range, sync::Arc};

use async_trait::async_trait;
use tikv_util::{
    codec::{
        bytes::{decode_bytes, encode_bytes},
        number::NumberEncoder,
    },
    info, warn,
};

use crate::schema::{self, DbInfo, SchemaDiff, TableInfo, STATE_PUBLIC};

const TIDB_SCHEMA_VERSION_KEY: &[u8] = b"SchemaVersionKeys";
const TIDB_SCHEMA_DIFF_PREFIX: &[u8] = b"Diff";
const TIDB_META_KEY_PREFIX: u8 = b'm';
const STRING_DATA_TYPE: u8 = b's';
const HASH_DATA_TYPE: u8 = b'h';

// Sync schema for keyspace_id if needed.
pub async fn sync_schema(
    kv_getter: Arc<dyn KvGetter>,
    keyspace_id: u32,
    cur_version: Option<i64>,
) -> Result<i64, String> {
    // Get schema version key from meta.
    let schema_version_data = kv_getter.get(&schema_version_key(keyspace_id)).await?;
    if schema_version_data.is_none() {
        return Err(format!("keyspace {} schema version not found", keyspace_id));
    }
    let schema_version = String::from_utf8(schema_version_data.unwrap())
        .unwrap()
        .parse::<i64>()
        .unwrap();
    if let Some(cur_version) = cur_version {
        if cur_version == schema_version {
            // Schema version not changed.
            return Ok(schema_version);
        }
        if cur_version > schema_version {
            warn!(
                "sync schema, but current version {} is greater than schema meta version {}, ignore it",
                cur_version, schema_version
            );
            return Ok(schema_version);
        }

        // Diff the schema version and sync schema.
        info!(
            "sync schema, current version is {}, schema meta version {}",
            cur_version, schema_version
        );
        let schema_diffs =
            get_schema_diff(kv_getter.clone(), cur_version..schema_version, keyspace_id).await?;
        // Apply schema diff.
    }
    // Schema not synced yet, start full sync schema.
    // TODO

    Ok(schema_version)
}

async fn get_schema_diff(
    kv_getter: Arc<dyn KvGetter>,
    range: Range<i64>, // Schema version range (exclusive_start, inclusive_end]
    keyspace_id: u32,
) -> Result<Vec<SchemaDiff>, String> {
    let (start, end) = (range.start, range.end);
    let mut schema_diff_keys = Vec::with_capacity((end - start) as usize);
    range.into_iter().for_each(|ver| {
        schema_diff_keys.push(schema_diff_key(keyspace_id, ver));
    });
    let schema_diffs = kv_getter.batch_get(&schema_diff_keys).await?;
    let mut schema_diffs_res = Vec::with_capacity(schema_diffs.len());
    for (idx, schema_diff) in schema_diffs.into_iter().enumerate() {
        if schema_diff.is_none() {
            return Err(format!(
                "keyspace {} schema diff ver {} for not found",
                keyspace_id,
                start + 1 + idx as i64
            ));
        }
        let schema_diff = schema_diff.unwrap();
        let res: serde_json::Result<SchemaDiff> = serde_json::from_slice(&schema_diff);
        match res {
            Ok(schema_diff) => {
                schema_diffs_res.push(schema_diff);
            }
            Err(err) => {
                return Err(format!(
                    "keyspace {} schema diff ver {} decode failed, err {:?}",
                    keyspace_id,
                    start + 1 + idx as i64,
                    err
                ));
            }
        }
    }
    Ok(schema_diffs_res)
}

fn schema_version_key(keyspace_id: u32) -> Vec<u8> {
    let mut key = api_version::ApiV2::get_txn_keyspace_prefix(keyspace_id);
    key.reserve(TIDB_SCHEMA_VERSION_KEY.len() + 2);
    key.push(TIDB_META_KEY_PREFIX);
    key.extend_from_slice(TIDB_SCHEMA_VERSION_KEY);
    key.push(STRING_DATA_TYPE);
    key
}

fn schema_diff_key(keyspace_id: u32, ver: i64) -> Vec<u8> {
    let ver_str = ver.to_string();
    let mut key = api_version::ApiV2::get_txn_keyspace_prefix(keyspace_id);
    key.reserve(TIDB_SCHEMA_DIFF_PREFIX.len() + ver_str.len() + 3);
    key.push(TIDB_META_KEY_PREFIX);
    key.extend_from_slice(TIDB_SCHEMA_DIFF_PREFIX);
    key.push(b':');
    key.extend_from_slice(ver_str.as_bytes());
    key.push(STRING_DATA_TYPE);
    key
}

#[async_trait]
pub trait KvGetter: Send + Sync {
    async fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, String>;
    async fn batch_get(&self, keys: &[Vec<u8>]) -> Result<Vec<Option<Vec<u8>>>, String>;
}
