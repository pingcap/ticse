// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{sync::Arc, time::Duration};

use api_version::ApiV2;
use cloud_encryption::{EncryptionKey, EncryptionKeyManager, MasterKey};
use kvengine::encryption_key_from_shard_properties;
use load_data::dispatcher::get_shard_meta;
use pd_client::PdClient;
use tikv_util::{box_err, info};

use crate::error::{Error, Result};

const GET_SHARD_META_TIMEOUT: Duration = Duration::from_secs(60);

/// Get the encryption key for a specific shard (region) that contains
/// `outer_key`.
///
/// This avoids relying on the `EncryptionKeyManager` keyspace-level cache, which
/// may not reflect partial encryption rollout across shards.
pub(crate) async fn load_encryption_key_for_key(
    outer_key: &[u8],
    pd_client: Arc<dyn PdClient>,
    encryption_key_manager: Arc<EncryptionKeyManager>,
    legacy_master_key: &MasterKey,
) -> Result<Option<EncryptionKey>> {
    let keyspace_id = match ApiV2::get_u32_keyspace_id_by_key(outer_key) {
        Some(id) => id,
        None => return Err(box_err!("missing keyspace_id in key")),
    };

    let shard_meta = get_shard_meta(pd_client, outer_key, GET_SHARD_META_TIMEOUT)
        .await
        .map_err(|err| {
            Error::Other(box_err!(
                "get shard meta failed: {:?}, keyspace_id: {}",
                err,
                keyspace_id
            ))
        })?;
    let snapshot = shard_meta.get_snapshot();

    let encryption_key = encryption_key_from_shard_properties(
        snapshot.get_properties(),
        encryption_key_manager.clone(),
        legacy_master_key,
    );
    match encryption_key.as_ref() {
        None => info!(
            "CMEK encryption key not found for shard";
            "keyspace_id" => keyspace_id,
            "shard_id" => shard_meta.shard_id,
        ),
        Some(key) => {
            info!(
                "CMEK encryption key found for shard";
                "keyspace_id" => keyspace_id,
                "shard_id" => shard_meta.shard_id,
                "key_id" => key.get_key_id(),
            );
        }
    }
    Ok(encryption_key)
}

/// Get an encryption key for a keyspace by sampling the shard that contains the
/// keyspace's start key.
///
/// This is a best-effort helper for APIs that only carry `keyspace_id` (and not
/// a specific key/range). Callers that have real keys should prefer
/// `load_encryption_key_for_key`.
pub(crate) async fn load_encryption_key_for_keyspace(
    keyspace_id: u32,
    pd_client: Arc<dyn PdClient>,
    encryption_key_manager: Arc<EncryptionKeyManager>,
    legacy_master_key: &MasterKey,
) -> Result<Option<EncryptionKey>> {
    let keyspace_start = ApiV2::get_txn_keyspace_range(keyspace_id).0;
    load_encryption_key_for_key(
        &keyspace_start,
        pd_client,
        encryption_key_manager,
        legacy_master_key,
    )
    .await
}
