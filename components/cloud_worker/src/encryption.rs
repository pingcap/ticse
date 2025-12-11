// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::{sync::Arc, time::Duration};

use api_version::ApiV2;
use cloud_encryption::{EncryptionKey, EncryptionKeyManager, MasterKey};
use kvengine::encryption_key_from_shard_properties;
use load_data::dispatcher::get_shard_meta;
use pd_client::PdClient;
use tikv_util::{box_err, warn};

use crate::error::{Error, Result};

const GET_SHARD_META_TIMEOUT: Duration = Duration::from_secs(60);

pub(crate) async fn fetch_encryption_key_from_tikv(
    keyspace_id: u32,
    pd_client: Arc<dyn PdClient>,
    encryption_key_manager: Arc<EncryptionKeyManager>,
    legacy_master_key: &MasterKey,
) -> Result<Option<EncryptionKey>> {
    match encryption_key_manager.current_key_by_keyspace(keyspace_id) {
        Ok(encryption_key) => return Ok(encryption_key),
        // "Unknown" means we don't have info yet; fall through to the fetch path.
        Err(cloud_encryption::EncryptionKeyError::EncryptionInfoUnknownForKeyspace(_)) => {}
        Err(e) => return Err(Error::EncryptionKeyError(e)),
    };

    // Fetch encryption info from TiKV's status server API.
    let (keyspace_start, keyspace_end) = ApiV2::get_txn_keyspace_range(keyspace_id);
    let shard_meta = get_shard_meta(pd_client, &keyspace_start, GET_SHARD_META_TIMEOUT)
        .await
        .map_err(|err| {
            Error::Other(box_err!(
                "get shard meta failed: {:?}, keyspace_id: {}",
                err,
                keyspace_id
            ))
        })?;
    let snapshot = shard_meta.get_snapshot();

    if snapshot.outer_start < keyspace_start || keyspace_end < snapshot.outer_end {
        // Would happen if the keyspace has not been created or has been merged.
        warn!("fetch_encryption_key_from_tikv: keyspace range mismatch"; "keyspace_id" => keyspace_id, "snapshot" => ?snapshot);
        return Err(box_err!("keyspace range mismatch"));
    }

    let encryption_key = encryption_key_from_shard_properties(
        snapshot.get_properties(),
        encryption_key_manager.clone(),
        &legacy_master_key,
    );
    if encryption_key.is_none() {
        encryption_key_manager.mark_keyspace_as_unencrypted(keyspace_id);
    }
    Ok(encryption_key)
}
