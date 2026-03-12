// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{sync::Arc, time::Duration};

use api_version::ApiV2;
use cloud_encryption::{
    current_data_key_from_encryption_meta_bytes, EncryptionKey, EncryptionKeyManager,
};
use dashmap::DashMap;
use encryption_conf_change::KeyspaceEncryptionMetaId;
use kvengine::{
    dfs::{Dfs, FileType, Options},
    get_shard_property, ENCRYPTION_META_KEY,
};
use lazy_static::lazy_static;
use load_data::dispatcher::get_shard_meta;
use pd_client::PdClient;
use tikv_util::{box_err, info, time::Instant, warn};

use crate::error::{Error, Result};

const GET_ENCRYPTION_META_TIMEOUT: Duration = Duration::from_secs(60);
const KEYSPACE_INFO_CACHE_TTL: Duration = Duration::from_secs(3 * 60 * 60);

#[derive(Clone, Debug)]
enum KeyspaceEncryptionInfo {
    Unencrypted,
    Encrypted(EncryptionKey),
}

#[derive(Clone, Debug)]
struct CachedKeyspaceEncryptionInfo {
    info: KeyspaceEncryptionInfo,
    cached_at: tikv_util::time::Instant,
}

lazy_static! {
    static ref KEYSPACE_ENCRYPTION_INFO_CACHE: DashMap<u32, CachedKeyspaceEncryptionInfo> =
        DashMap::new();
}

fn get_cached_keyspace_encryption_info(keyspace_id: u32) -> Option<KeyspaceEncryptionInfo> {
    let Some(entry) = KEYSPACE_ENCRYPTION_INFO_CACHE.get(&keyspace_id) else {
        return None;
    };
    if entry.cached_at.saturating_elapsed() > KEYSPACE_INFO_CACHE_TTL {
        // Treat expired entries as cache misses; a subsequent
        // `set_cached_keyspace_encryption_info` will overwrite stale data.
        return None;
    }
    Some(entry.info.clone())
}

fn set_cached_keyspace_encryption_info(keyspace_id: u32, info: KeyspaceEncryptionInfo) {
    KEYSPACE_ENCRYPTION_INFO_CACHE.insert(
        keyspace_id,
        CachedKeyspaceEncryptionInfo {
            info,
            cached_at: tikv_util::time::Instant::now_coarse(),
        },
    );
}

async fn get_encryption_meta_by_keyspace_id(
    pd_client: Arc<dyn PdClient>,
    dfs: Arc<dyn Dfs>,
    keyspace_id: u32,
) -> Result<Option<Vec<u8>>> {
    let keyspace_start = ApiV2::get_txn_keyspace_range(keyspace_id).0;

    let start_time = Instant::now_coarse();
    let mut retry = 0;
    loop {
        if start_time.saturating_elapsed() >= GET_ENCRYPTION_META_TIMEOUT {
            return Err(Error::Other(box_err!(
                "CMEK get-meta timed out, keyspace_id={}",
                keyspace_id
            )));
        }
        if retry > 0 {
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        retry += 1;

        let pd_client_for_status = pd_client.clone();
        let join = tokio::task::spawn_blocking(move || {
            let mgr = encryption_conf_change::EncryptionConfChangeManager::new(
                pd_client_for_status,
                encryption_conf_change::OwnerCheckMode::Disabled,
            );
            mgr.load_keyspace_encryption_status_from_pd(keyspace_id)
        })
        .await;

        let mut keyspace_not_found_in_pd = false;
        let selection = match join {
            Ok(Ok(s)) => Some(s.select_meta_id(false)),
            Ok(Err(e)) if e.is_keyspace_not_found() => {
                // This should typically only happen in test environments,
                // where the mock PD may not populate keyspace meta. Fall back
                // to the original shard-meta path.
                warn!(
                    "CMEK get-meta: keyspace not found in PD; this should typically only happen in tests, falling back to shard meta";
                    "keyspace_id" => keyspace_id,
                    "err" => ?e,
                );
                keyspace_not_found_in_pd = true;
                None
            }
            Ok(Err(e)) => {
                warn!(
                    "CMEK get-meta: load_keyspace_encryption_status_from_pd failed";
                    "keyspace_id" => keyspace_id,
                    "err" => ?e,
                );
                continue;
            }
            Err(e) => {
                warn!(
                    "CMEK get-meta: load_keyspace_encryption_status_from_pd join failed";
                    "keyspace_id" => keyspace_id,
                    "err" => ?e,
                );
                continue;
            }
        };
        if let Some(selection) = selection {
            match selection {
                KeyspaceEncryptionMetaId::Unencrypted => return Ok(None),
                KeyspaceEncryptionMetaId::MetaFileId(current_file_id) => {
                    let opts = Options::default().with_type(FileType::EncryptionDict);
                    let meta_bytes = match dfs.read_file(current_file_id, opts).await {
                        Ok(bytes) => bytes.to_vec(),
                        Err(e) => {
                            warn!(
                                "CMEK get-meta: read encryption meta from DFS failed";
                                "keyspace_id" => keyspace_id,
                                "current_file_id" => current_file_id,
                                "err" => ?e,
                            );
                            continue;
                        }
                    };
                    return Ok(Some(meta_bytes));
                }
                KeyspaceEncryptionMetaId::UnavailableInPd => {}
            }
        }

        let remaining = GET_ENCRYPTION_META_TIMEOUT
            .checked_sub(start_time.saturating_elapsed())
            .unwrap_or_default();
        let attempt_timeout = remaining.min(Duration::from_secs(5));
        let changeset = get_shard_meta(pd_client.clone(), &keyspace_start, attempt_timeout)
            .await
            .map_err(|e| Error::Other(Box::new(e)))?;
        let snapshot = changeset.get_snapshot();
        let meta_bytes = get_shard_property(ENCRYPTION_META_KEY, snapshot.get_properties());
        match meta_bytes {
            Some(bytes) => return Ok(Some(bytes)),
            None => {
                if keyspace_not_found_in_pd {
                    return Ok(None);
                }
                warn!(
                    "CMEK get-meta: no encryption meta in shard properties";
                    "keyspace_id" => keyspace_id,
                    "shard_id" => changeset.get_shard_id(),
                );
                continue;
            }
        }
    }
}

/// Get the encryption key for a keyspace, if encryption is enabled.
///
/// In the common case, this consults PD keyspace config and reads the stable
/// `EncryptionMeta` version from DFS using PD
/// `encryption_meta_current_file_id`, so the worker won't encrypt with a key
/// that hasn't rolled out to all regions yet.
///
/// Only when encryption is enabled but PD reports the meta id as unavailable,
/// it falls back to querying the leader store's shard meta
/// (`/kvengine/meta/<shard_id>`).
///
/// The only case when the meta id is unavailable in PD is when the keyspace is
/// created with CMEK (not through the enable CMEK operation) and it has not
/// gone through the key rotation process yet, so any region within the keyspace
/// should return the same encryption meta.
///
/// TODO: backfill PD `current_file_id` for such cases to simplify the worker
/// logic and eventually remove the shard-meta fallback.
pub(crate) async fn load_encryption_key_for_keyspace(
    keyspace_id: u32,
    pd_client: Arc<dyn PdClient>,
    dfs: Arc<dyn Dfs>,
    encryption_key_manager: Arc<EncryptionKeyManager>,
) -> Result<Option<EncryptionKey>> {
    if let Some(info) = get_cached_keyspace_encryption_info(keyspace_id) {
        return Ok(match info {
            KeyspaceEncryptionInfo::Unencrypted => None,
            KeyspaceEncryptionInfo::Encrypted(key) => Some(key),
        });
    }

    let meta_bytes = get_encryption_meta_by_keyspace_id(pd_client, dfs, keyspace_id).await?;
    let encryption_key = match meta_bytes {
        None => {
            encryption_key_manager.mark_keyspace_as_unencrypted(keyspace_id);
            set_cached_keyspace_encryption_info(keyspace_id, KeyspaceEncryptionInfo::Unencrypted);
            info!(
                "CMEK encryption not enabled for keyspace";
                "keyspace_id" => keyspace_id,
            );
            None
        }
        Some(meta_bytes) => {
            let key = current_data_key_from_encryption_meta_bytes(
                encryption_key_manager.clone(),
                &meta_bytes,
            )?;
            info!(
                "CMEK encryption key found for keyspace";
                "keyspace_id" => keyspace_id,
                "key_id" => key.get_key_id(),
            );
            set_cached_keyspace_encryption_info(
                keyspace_id,
                KeyspaceEncryptionInfo::Encrypted(key.clone()),
            );
            Some(key)
        }
    };

    Ok(encryption_key)
}
