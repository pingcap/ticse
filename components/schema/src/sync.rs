// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::{ops::Range, sync::Arc};

use api_version::ApiV2;
use async_trait::async_trait;
use tikv_util::{codec::bytes::encode_bytes, info, warn};

use crate::{
    load_schema,
    schema::{DbInfo, SchemaDiff},
    KvScanner,
};

const TIDB_SCHEMA_VERSION_KEY: &[u8] = b"SchemaVersionKey";
const TIDB_SCHEMA_DIFF_PREFIX: &[u8] = b"Diff";
const TIDB_META_KEY_PREFIX: u8 = b'm';
const STRING_DATA_TYPE: u8 = b's';

// Sync schema for keyspace_id if needed.
pub async fn sync_schema(
    kv_getter: Arc<dyn KvGetter>,
    kv_scanner: Arc<dyn KvScanner>,
    keyspace_id: u32,
    cur_version: Option<i64>,
) -> Result<(i64, Vec<DbInfo>), String> {
    // Get schema version key from meta.
    let schema_version_data = kv_getter.get(&schema_version_key(keyspace_id)).await?;
    // This is a empty keyspace.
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
            return Ok((schema_version, vec![]));
        }
        if cur_version > schema_version {
            warn!(
                "sync schema, but current version {} is greater than schema meta version {}, ignore it",
                cur_version, schema_version
            );
        }

        // TODO: support apply diff meta.
        // // Diff the schema version and sync schema.
        // info!(
        //     "sync schema, current version is {}, schema meta version {}",
        //     cur_version, schema_version
        // );
        // let schema_diffs =
        //     get_schema_diff(kv_getter.clone(), cur_version..schema_version,
        // keyspace_id).await?; // Apply schema diff.
    }

    // Full load schema from meta.
    let keyspace_prefix = ApiV2::get_txn_keyspace_prefix(keyspace_id);
    let db_infos = load_schema(kv_scanner, &keyspace_prefix).await?;
    Ok((schema_version, db_infos))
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
    let encoded_key = encode_bytes(TIDB_SCHEMA_VERSION_KEY);
    key.reserve(encoded_key.len() + 1 + 8);
    key.push(TIDB_META_KEY_PREFIX);
    key.extend_from_slice(&encoded_key);
    let encoded_data_type = (STRING_DATA_TYPE as u64).to_be_bytes();
    key.extend_from_slice(&encoded_data_type);
    key
}

fn schema_diff_key(keyspace_id: u32, ver: i64) -> Vec<u8> {
    let ver_str = ver.to_string();
    let mut key = api_version::ApiV2::get_txn_keyspace_prefix(keyspace_id);
    let encoded_key = encode_bytes(TIDB_SCHEMA_DIFF_PREFIX);
    key.reserve(encoded_key.len() + ver_str.len() + 1 + 1 + 8);
    key.push(TIDB_META_KEY_PREFIX);
    key.extend_from_slice(TIDB_SCHEMA_DIFF_PREFIX);
    key.push(b':');
    key.extend_from_slice(ver_str.as_bytes());
    let encoded_data_type = (STRING_DATA_TYPE as u64).to_be_bytes();
    key.extend_from_slice(&encoded_data_type);
    key
}

#[async_trait]
pub trait KvGetter: Send + Sync {
    async fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, String>;
    async fn batch_get(&self, keys: &[Vec<u8>]) -> Result<Vec<Option<Vec<u8>>>, String>;
}
