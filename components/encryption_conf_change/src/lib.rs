// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{collections::HashMap, sync::Arc};

use api_version::ApiV2;
use cloud_encryption::KeyspaceEncryptionConfig;
use hyper::{Body, Request, StatusCode, Uri};
use kvengine::dfs;
use kvenginepb::EncryptionMeta;
use pd_client::{PdClient, RegionInfo};
use protobuf::Message;
use security::{HttpClient, SecurityManager};
use serde::{Deserialize, Serialize};
use txn_types::Key;

const KEYSPACE_CONFIG_ENCRYPTION_META_CURRENT_FILE_ID: &str = "encryption_meta_current_file_id";
const KEYSPACE_CONFIG_ENCRYPTION_META_NEXT_FILE_ID: &str = "encryption_meta_next_file_id";
const KEYSPACE_CONFIG_ENCRYPTION: &str = "encryption";

#[derive(Clone, Debug, thiserror::Error)]
pub enum EncryptionConfChangeError {
    #[error("keyspace not found: {0}")]
    KeyspaceNotFound(u32),
    #[error("{0}")]
    Failed(String),
}

impl EncryptionConfChangeError {
    pub fn new(msg: impl Into<String>) -> Self {
        Self::Failed(msg.into())
    }

    pub fn is_keyspace_not_found(&self) -> bool {
        matches!(self, Self::KeyspaceNotFound(_))
    }
}

impl From<String> for EncryptionConfChangeError {
    fn from(msg: String) -> Self {
        Self::Failed(msg)
    }
}

impl From<&str> for EncryptionConfChangeError {
    fn from(msg: &str) -> Self {
        Self::Failed(msg.to_owned())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PdEncryptionMetaState {
    pub current_file_id: u64,
    pub next_file_id: u64,
}

#[derive(Clone, Debug)]
pub struct PdKeyspaceEncryptionStatus {
    pub keyspace_id: u32,
    pub keyspace_name: String,
    pub encryption_config: Option<KeyspaceEncryptionConfig>,
    pub meta_state: PdEncryptionMetaState,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyspaceEncryptionMetaId {
    /// Keyspace is not encrypted in the selected (stable/latest) view.
    Unencrypted,
    /// PD indicates the encryption meta can be fetched via DFS with this file
    /// id.
    MetaFileId(u64),
    /// Encryption is enabled, but PD does not have a usable file id yet.
    ///
    /// Callers may choose to fall back to in-memory cached encryption meta.
    UnavailableInPd,
}

impl PdKeyspaceEncryptionStatus {
    /// Selects the encryption meta file id according to PD keyspace state.
    ///
    /// - `latest_unstable=false` returns the stable view (usually
    ///   `current_file_id`)
    /// - `latest_unstable=true` returns the latest view (uses `next_file_id` if
    ///   set)
    pub fn select_meta_id(&self, latest_unstable: bool) -> KeyspaceEncryptionMetaId {
        use KeyspaceEncryptionMetaId::*;

        let encryption_enabled = self
            .encryption_config
            .as_ref()
            .is_some_and(|config| config.enabled);
        if !encryption_enabled {
            return Unencrypted;
        }

        match (
            self.meta_state.current_file_id,
            self.meta_state.next_file_id,
            latest_unstable,
        ) {
            // This only happens when a keyspace is created with CMEK enabled
            // and has not gone through a key rotation yet.
            // TODO: Backfill `current_file_id` later to eliminate this case.
            (0, 0, _) => UnavailableInPd,
            // Stable view has not switched to an encryption meta yet, even if
            // PD has already staged the first `next_file_id`.
            (0, _, false) => Unencrypted,
            // Latest view prefers the staged `next_file_id` when PD has one.
            (_, next, true) if next != 0 => MetaFileId(next),
            // Remaining cases always have `current_file_id != 0`, so both the
            // stable view and latest-without-next fall back to `current`.
            (current, ..) => MetaFileId(current),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pd_status(
        enabled: bool,
        current_file_id: u64,
        next_file_id: u64,
    ) -> PdKeyspaceEncryptionStatus {
        let encryption_config = enabled.then(|| KeyspaceEncryptionConfig {
            enabled: true,
            ..Default::default()
        });

        PdKeyspaceEncryptionStatus {
            keyspace_id: 1,
            keyspace_name: "test".to_owned(),
            encryption_config,
            meta_state: PdEncryptionMetaState {
                current_file_id,
                next_file_id,
            },
        }
    }

    #[test]
    fn test_select_meta_id() {
        use KeyspaceEncryptionMetaId::*;

        let cases = [
            (false, 0, 0, false, Unencrypted),
            (false, 10, 20, true, Unencrypted),
            (true, 0, 0, false, UnavailableInPd),
            (true, 0, 0, true, UnavailableInPd),
            (true, 0, 20, false, Unencrypted),
            (true, 0, 20, true, MetaFileId(20)),
            (true, 10, 0, false, MetaFileId(10)),
            (true, 10, 0, true, MetaFileId(10)),
            (true, 10, 20, false, MetaFileId(10)),
            (true, 10, 20, true, MetaFileId(20)),
        ];

        for (enabled, current_file_id, next_file_id, latest_unstable, expected) in cases {
            let status = pd_status(enabled, current_file_id, next_file_id);
            assert_eq!(status.select_meta_id(latest_unstable), expected);
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum EncryptionMetaLoadError {
    #[error("dfs error: {0}")]
    Dfs(#[from] dfs::Error),
    #[error("failed to decode encryption meta file_id {file_id}: {source}")]
    Decode {
        file_id: u64,
        source: protobuf::ProtobufError,
    },
}

pub async fn load_encryption_meta_from_dfs(
    fs: Arc<dyn dfs::Dfs>,
    meta_file_id: u64,
) -> Result<Arc<EncryptionMeta>, EncryptionMetaLoadError> {
    let mut opts = dfs::Options::default();
    opts.file_type = dfs::FileType::EncryptionDict;

    let meta_bytes = fs.read_file(meta_file_id, opts).await?;
    let mut meta = EncryptionMeta::default();
    meta.merge_from_bytes(&meta_bytes)
        .map_err(|e| EncryptionMetaLoadError::Decode {
            file_id: meta_file_id,
            source: e,
        })?;

    // Intentionally do not validate `meta.keyspace_id` here, because after
    // restore the cluster may reuse an existing encryption meta file for a
    // different keyspace.
    Ok(Arc::new(meta))
}

#[derive(Clone, Debug)]
pub struct GenMetaRequest {
    pub keyspace_id: u32,
    pub mode: EncryptionMetaGenMode,
}

#[derive(Clone, Debug)]
pub struct GenMetaResult {
    pub gen_meta: EncryptionMetaGenResponse,
    pub pd_before: PdEncryptionMetaState,
    pub pd_after: PdEncryptionMetaState,
    pub pd_updated: bool,
}

#[derive(Debug)]
struct GenMetaTarget {
    region_id: u64,
    store_status_addr: String,
}

pub struct EncryptionConfChangeManager {
    pd_client: Arc<dyn PdClient>,
}

impl EncryptionConfChangeManager {
    pub fn new(pd_client: Arc<dyn PdClient>) -> Self {
        Self { pd_client }
    }

    pub fn load_keyspace_encryption_status_from_pd(
        &self,
        keyspace_id: u32,
    ) -> Result<PdKeyspaceEncryptionStatus, EncryptionConfChangeError> {
        let meta = self.load_keyspace_meta_from_pd(keyspace_id)?;
        let config = meta.get_config();

        if let Some(invalid_key) = config.keys().find(|k| {
            k.starts_with("encryption_meta_")
                && k.as_str() != KEYSPACE_CONFIG_ENCRYPTION_META_CURRENT_FILE_ID
                && k.as_str() != KEYSPACE_CONFIG_ENCRYPTION_META_NEXT_FILE_ID
        }) {
            return Err(
                format!("invalid legacy key in PD keyspace config: {}", invalid_key).into(),
            );
        }

        let current_file_id =
            parse_keyspace_config_u64(config, KEYSPACE_CONFIG_ENCRYPTION_META_CURRENT_FILE_ID)?
                .unwrap_or(0);
        let next_file_id =
            parse_keyspace_config_u64(config, KEYSPACE_CONFIG_ENCRYPTION_META_NEXT_FILE_ID)?
                .unwrap_or(0);
        validate_ids(PdEncryptionMetaState {
            current_file_id,
            next_file_id,
        })?;

        let encryption_config = config
            .get(KEYSPACE_CONFIG_ENCRYPTION)
            .and_then(|s| serde_json::from_str::<KeyspaceEncryptionConfig>(s).ok());

        Ok(PdKeyspaceEncryptionStatus {
            keyspace_id: meta.get_id(),
            keyspace_name: meta.get_name().to_owned(),
            encryption_config,
            meta_state: PdEncryptionMetaState {
                current_file_id,
                next_file_id,
            },
        })
    }

    fn load_pd_state_for_gen_meta(
        &self,
        keyspace_id: u32,
        mode: &EncryptionMetaGenMode,
    ) -> Result<PdEncryptionMetaState, EncryptionConfChangeError> {
        let pd_state = self
            .load_keyspace_encryption_status_from_pd(keyspace_id)?
            .meta_state;
        if pd_state.next_file_id != 0 {
            return Err(format!(
                "Precheck failed: keyspace {} already has a pending rotation: current_file_id={}, next_file_id={}",
                keyspace_id, pd_state.current_file_id, pd_state.next_file_id
            )
            .into());
        }
        if matches!(mode, EncryptionMetaGenMode::RotateDataKey { .. })
            && pd_state.current_file_id == 0
        {
            return Err(format!(
                "Precheck failed: keyspace {} has no current encryption meta (PD current_file_id=0). Use --mode enable-cmek first.",
                keyspace_id
            )
            .into());
        }
        Ok(pd_state)
    }

    fn build_pd_http_client(
        &self,
    ) -> Result<(Arc<SecurityManager>, HttpClient), EncryptionConfChangeError> {
        let security_mgr = self.pd_client.get_security_mgr();
        let http_client = security_mgr
            .http_client(hyper::Client::builder())
            .map_err(|e| {
                EncryptionConfChangeError::new(format!("failed to build http client: {}", e))
            })?;
        Ok((security_mgr, http_client))
    }

    async fn resolve_gen_meta_target(
        &self,
        pd_client: &dyn PdClient,
        keyspace_id: u32,
    ) -> Result<GenMetaTarget, EncryptionConfChangeError> {
        let ks_start_key = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
        let encoded_start_key = Key::from_raw(&ks_start_key).into_encoded();
        let first_region_info = pd_client
            .get_region_info_async(&encoded_start_key)
            .await
            .map_err(|e| {
                EncryptionConfChangeError::new(format!("Failed to get first region: {}", e))
            })?;

        let region_id = first_region_info.region.get_id();
        let leader = first_region_info
            .leader
            .as_ref()
            .ok_or_else(|| format!("No leader found for first region {}", region_id))?;
        let leader_store = pd_client
            .get_store_async(leader.get_store_id())
            .await
            .map_err(|e| {
                EncryptionConfChangeError::new(format!("Failed to get leader store: {}", e))
            })?;

        let store_status_addr = leader_store.get_status_address().to_owned();
        if store_status_addr.is_empty() {
            return Err(format!("store {} has empty status address", leader.get_store_id()).into());
        }

        Ok(GenMetaTarget {
            region_id,
            store_status_addr,
        })
    }

    async fn request_gen_meta(
        &self,
        security_mgr: &SecurityManager,
        http_client: &HttpClient,
        store_status_addr: &str,
        keyspace_id: u32,
        region_id: u64,
        mode: &EncryptionMetaGenMode,
    ) -> Result<EncryptionMetaGenResponse, EncryptionConfChangeError> {
        generate_encryption_meta(
            security_mgr,
            http_client,
            store_status_addr,
            keyspace_id,
            region_id,
            mode.clone(),
        )
        .await
    }

    async fn apply_gen_meta_to_pd(
        &self,
        keyspace_id: u32,
        pd_before: PdEncryptionMetaState,
        mode: &EncryptionMetaGenMode,
        gen_resp: EncryptionMetaGenResponse,
    ) -> Result<GenMetaResult, EncryptionConfChangeError> {
        if gen_resp.file_id == 0 {
            return Err("Invalid generated file_id=0".into());
        }

        if gen_resp.new_data_key_generated == Some(false) {
            if gen_resp.file_id != pd_before.current_file_id {
                return Err(format!(
                    "Unexpected generated file_id={} when rotation is skipped; expected current_file_id={}",
                    gen_resp.file_id, pd_before.current_file_id
                )
                .into());
            }
            return Ok(GenMetaResult {
                gen_meta: gen_resp,
                pd_before,
                pd_after: pd_before,
                pd_updated: false,
            });
        }

        if gen_resp.file_id <= pd_before.current_file_id {
            return Err(format!(
                "Invalid generated file_id={}: must be greater than PD current_file_id={}",
                gen_resp.file_id, pd_before.current_file_id
            )
            .into());
        }

        let target_state = PdEncryptionMetaState {
            current_file_id: pd_before.current_file_id,
            next_file_id: gen_resp.file_id,
        };

        let mut extra_config = HashMap::new();
        if let EncryptionMetaGenMode::EnableCmek {
            cmek_id,
            vendor,
            region,
            endpoint,
        } = mode
        {
            let encryption_cfg = KeyspaceEncryptionConfig {
                enabled: true,
                cmek_id: Some(cmek_id.to_owned()),
                vendor: Some(vendor.to_owned()),
                region: region.clone(),
                endpoint: endpoint.clone(),
                ..Default::default()
            };
            let encryption_json = serde_json::to_string(&encryption_cfg)
                .map_err(|e| EncryptionConfChangeError::new(format!("Serialize failed: {}", e)))?;
            extra_config.insert(KEYSPACE_CONFIG_ENCRYPTION.to_owned(), encryption_json);
        }

        let pd_after = self
            .update_keyspace_config(keyspace_id, pd_before, target_state, extra_config)
            .await?;
        Ok(GenMetaResult {
            gen_meta: gen_resp,
            pd_before,
            pd_after,
            pd_updated: true,
        })
    }

    pub async fn handle_gen_meta(
        &self,
        req: GenMetaRequest,
    ) -> Result<GenMetaResult, EncryptionConfChangeError> {
        let GenMetaRequest { keyspace_id, mode } = req;

        let pd_before = self.load_pd_state_for_gen_meta(keyspace_id, &mode)?;
        let (security_mgr, http_client) = self.build_pd_http_client()?;
        let target = self
            .resolve_gen_meta_target(self.pd_client.as_ref(), keyspace_id)
            .await?;
        let gen_resp = self
            .request_gen_meta(
                security_mgr.as_ref(),
                &http_client,
                &target.store_status_addr,
                keyspace_id,
                target.region_id,
                &mode,
            )
            .await?;

        self.apply_gen_meta_to_pd(keyspace_id, pd_before, &mode, gen_resp)
            .await
    }

    pub async fn update_keyspace_config(
        &self,
        keyspace_id: u32,
        expected: PdEncryptionMetaState,
        target: PdEncryptionMetaState,
        extra_config: HashMap<String, String>,
    ) -> Result<PdEncryptionMetaState, EncryptionConfChangeError> {
        let expected = validate_ids(expected)?;
        let target = validate_ids(target)?;

        let current = self
            .load_keyspace_encryption_status_from_pd(keyspace_id)?
            .meta_state;
        if current != expected {
            return Err(format!(
                "PD encryption meta file ID state changed concurrently: expected current_file_id={}, next_file_id={}, actual current_file_id={}, next_file_id={}",
                expected.current_file_id,
                expected.next_file_id,
                current.current_file_id,
                current.next_file_id
            )
            .into());
        }

        let mut config = build_ids_config(target);
        config.extend(extra_config);

        self.pd_client
            .patch_keyspace_config(keyspace_id, config)
            .await
            .map_err(|e| {
                EncryptionConfChangeError::new(format!("patch_keyspace_config failed: {}", e))
            })?;

        let updated = self
            .load_keyspace_encryption_status_from_pd(keyspace_id)?
            .meta_state;
        if updated != target {
            return Err(format!(
                "PD encryption meta file ID state verification failed after update: expected current_file_id={}, next_file_id={}, actual current_file_id={}, next_file_id={}",
                target.current_file_id,
                target.next_file_id,
                updated.current_file_id,
                updated.next_file_id
            )
            .into());
        }

        Ok(updated)
    }

    fn load_keyspace_meta_from_pd(
        &self,
        keyspace_id: u32,
    ) -> Result<kvproto::keyspacepb::KeyspaceMeta, EncryptionConfChangeError> {
        let mut metas = self
            .pd_client
            .get_all_keyspaces(Some(keyspace_id), Some(1))
            .map_err(|e| EncryptionConfChangeError::new(e.to_string()))?;

        let meta = metas
            .pop()
            .ok_or(EncryptionConfChangeError::KeyspaceNotFound(keyspace_id))?;
        if meta.get_id() != keyspace_id {
            return Err(EncryptionConfChangeError::KeyspaceNotFound(keyspace_id));
        }
        Ok(meta)
    }
}

fn validate_ids(
    state: PdEncryptionMetaState,
) -> Result<PdEncryptionMetaState, EncryptionConfChangeError> {
    if state.next_file_id != 0 && state.next_file_id <= state.current_file_id {
        return Err(format!(
            "invalid encryption meta file ID state: next_file_id must be 0 or > current_file_id; got current_file_id={}, next_file_id={}",
            state.current_file_id, state.next_file_id
        )
        .into());
    }
    Ok(state)
}

fn build_ids_config(state: PdEncryptionMetaState) -> HashMap<String, String> {
    let mut config = HashMap::new();
    config.insert(
        KEYSPACE_CONFIG_ENCRYPTION_META_CURRENT_FILE_ID.to_string(),
        state.current_file_id.to_string(),
    );
    config.insert(
        KEYSPACE_CONFIG_ENCRYPTION_META_NEXT_FILE_ID.to_string(),
        state.next_file_id.to_string(),
    );
    config
}

fn parse_keyspace_config_u64(
    config: &HashMap<String, String>,
    key: &str,
) -> Result<Option<u64>, EncryptionConfChangeError> {
    let Some(value) = config.get(key) else {
        return Ok(None);
    };
    let parsed = value.parse::<u64>().map_err(|e| {
        EncryptionConfChangeError::new(format!(
            "invalid {} in PD keyspace config: value={:?}, err={}",
            key, value, e
        ))
    })?;
    Ok(Some(parsed))
}

fn build_uri(
    security_mgr: &SecurityManager,
    addr: &str,
    path: &str,
) -> Result<Uri, EncryptionConfChangeError> {
    let addr = normalize_addr(addr);
    if addr.is_empty() {
        return Err("empty http address".into());
    }
    let path = path.trim_start_matches('/');
    security_mgr
        .build_uri(format!("{}/{}", addr, path))
        .map_err(|e| EncryptionConfChangeError::new(e.to_string()))
}

fn normalize_addr(addr: &str) -> String {
    addr.trim_start_matches("http://")
        .trim_start_matches("https://")
        .trim_end_matches('/')
        .to_owned()
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EncryptionMetaGenRequest {
    pub keyspace_id: u32,
    pub region_id: u64,
    #[serde(flatten)]
    pub mode: EncryptionMetaGenMode,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum EncryptionMetaGenMode {
    RotateDataKey {
        #[serde(skip_serializing_if = "Option::is_none")]
        max_data_key_age: Option<u64>,
    },
    EnableCmek {
        cmek_id: String,
        vendor: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        region: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        endpoint: Option<String>,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EncryptionMetaGenResponse {
    pub file_id: u64,
    pub data_key_id: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub new_data_key_generated: Option<bool>,
}

pub async fn generate_encryption_meta(
    security_mgr: &SecurityManager,
    http_client: &HttpClient,
    store_status_addr: &str,
    keyspace_id: u32,
    region_id: u64,
    mode: EncryptionMetaGenMode,
) -> Result<EncryptionMetaGenResponse, EncryptionConfChangeError> {
    let uri = build_uri(security_mgr, store_status_addr, "/encryption/gen-meta")?;

    let req_body = EncryptionMetaGenRequest {
        keyspace_id,
        region_id,
        mode: mode.clone(),
    };
    let body_bytes = serde_json::to_vec(&req_body)
        .map_err(|e| EncryptionConfChangeError::new(format!("Serialize failed: {}", e)))?;

    let req = Request::post(uri)
        .body(Body::from(body_bytes))
        .map_err(|e| EncryptionConfChangeError::new(format!("Failed to build request: {}", e)))?;

    let resp = http_client
        .request(req)
        .await
        .map_err(|e| EncryptionConfChangeError::new(format!("Request failed: {}", e)))?;

    let status = resp.status();
    let body = hyper::body::to_bytes(resp.into_body())
        .await
        .map_err(|e| EncryptionConfChangeError::new(format!("Failed to read response: {}", e)))?;

    if !status.is_success() {
        return Err(format!(
            "encryption/gen-meta failed: {}",
            String::from_utf8_lossy(&body)
        )
        .into());
    }

    serde_json::from_slice(&body)
        .map_err(|e| EncryptionConfChangeError::new(format!("Failed to parse response: {}", e)))
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EncryptionMetaSyncLatestRequest {
    pub keyspace_id: u32,
    pub region_id: u64,
    pub current_file_id: u64,
    pub next_file_id: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EncryptionMetaSyncLatestResponse {
    pub file_id: u64,
    pub data_key_id: u32,
    pub synced: bool,
}

pub async fn sync_region_encryption_meta(
    pd_client: &dyn PdClient,
    security_mgr: &SecurityManager,
    http_client: &HttpClient,
    keyspace_id: u32,
    region_id: u64,
    leader_store_id: u64,
    current_file_id: u64,
    next_file_id: u64,
) -> Result<EncryptionMetaSyncLatestResponse, EncryptionConfChangeError> {
    let req_body = EncryptionMetaSyncLatestRequest {
        keyspace_id,
        region_id,
        current_file_id,
        next_file_id,
    };
    let body_bytes = serde_json::to_vec(&req_body)
        .map_err(|e| EncryptionConfChangeError::new(format!("Serialize failed: {}", e)))?;

    const MAX_ATTEMPTS: usize = 3;
    let mut store_id = leader_store_id;

    for attempt in 0..MAX_ATTEMPTS {
        let store = pd_client
            .get_store_async(store_id)
            .await
            .map_err(|e| EncryptionConfChangeError::new(format!("Failed to get store: {}", e)))?;

        let uri = build_uri(
            security_mgr,
            store.get_status_address(),
            "/encryption/sync-latest",
        )?;

        let req = Request::post(uri)
            .body(Body::from(body_bytes.clone()))
            .map_err(|e| {
                EncryptionConfChangeError::new(format!("Failed to build request: {}", e))
            })?;

        let resp = http_client
            .request(req)
            .await
            .map_err(|e| EncryptionConfChangeError::new(format!("Request failed: {}", e)))?;

        let status = resp.status();
        let body = hyper::body::to_bytes(resp.into_body()).await.map_err(|e| {
            EncryptionConfChangeError::new(format!("Failed to read response: {}", e))
        })?;

        if status.is_success() {
            return serde_json::from_slice(&body).map_err(|e| {
                EncryptionConfChangeError::new(format!("Failed to parse response: {}", e))
            });
        }

        // Retry on conflicts / not found, which are commonly caused by leader changes.
        if (status == StatusCode::CONFLICT || status == StatusCode::NOT_FOUND)
            && attempt + 1 < MAX_ATTEMPTS
        {
            let leader = pd_client
                .get_region_leader_by_id(region_id)
                .await
                .map_err(|e| {
                    EncryptionConfChangeError::new(format!("Failed to get region leader: {}", e))
                })?;
            let (_, leader_peer) =
                leader.ok_or_else(|| format!("Region {} not found in PD", region_id))?;
            store_id = leader_peer.get_store_id();
            continue;
        }

        if status == StatusCode::CONFLICT {
            return Err(format!(
                "Conflict (leader may have changed): {}",
                String::from_utf8_lossy(&body)
            )
            .into());
        }

        return Err(format!(
            "encryption/sync-latest failed ({}): {}",
            status,
            String::from_utf8_lossy(&body)
        )
        .into());
    }

    Err("unreachable".into())
}

pub struct KeyspaceRegionScanner {
    current_key: Vec<u8>,
    end_key: Vec<u8>,
    finished: bool,
}

impl KeyspaceRegionScanner {
    pub fn for_keyspace(keyspace_id: u32) -> Self {
        let start_key = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
        let end_key = ApiV2::get_keyspace_end_by_id(keyspace_id);
        Self {
            current_key: Key::from_raw(&start_key).into_encoded(),
            end_key: Key::from_raw(&end_key).into_encoded(),
            finished: false,
        }
    }

    pub async fn next_region_async(
        &mut self,
        pd_client: &dyn PdClient,
    ) -> Result<Option<RegionInfo>, EncryptionConfChangeError> {
        if self.finished
            || self.current_key.is_empty()
            || self.current_key.as_slice() >= self.end_key.as_slice()
        {
            self.finished = true;
            return Ok(None);
        }

        let current_key = self.current_key.clone();
        let region_info = pd_client
            .get_region_info_async(&current_key)
            .await
            .map_err(|e| {
                EncryptionConfChangeError::new(format!("Failed to get region info: {}", e))
            })?;

        let region_id = region_info.region.get_id();
        let region_end = region_info.region.get_end_key().to_vec();
        let at_keyspace_end =
            !region_end.is_empty() && region_end.as_slice() >= self.end_key.as_slice();

        if at_keyspace_end || region_end.is_empty() {
            self.finished = true;
            return Ok(Some(region_info));
        }

        if region_end == self.current_key {
            return Err(format!(
                "Region {} end key does not advance scan progress",
                region_id
            )
            .into());
        }

        self.current_key = region_end;
        Ok(Some(region_info))
    }
}
