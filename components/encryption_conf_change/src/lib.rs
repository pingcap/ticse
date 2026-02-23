// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashMap,
    error::Error as StdError,
    fmt,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use api_version::ApiV2;
use cloud_encryption::KeyspaceEncryptionConfig;
use hyper::{Body, Request, StatusCode, Uri};
use kvproto::metapb::Store;
use log::{error, info};
use pd_client::{PdClient, RegionInfo};
use security::{HttpClient, SecurityManager};
use serde::{Deserialize, Serialize};
use tokio::sync::watch;
use txn_types::Key;

pub const DEFAULT_SYNC_LATEST_TIMEOUT: Duration = Duration::from_secs(30);
const DEFAULT_REMOTE_START_ROLLOUT_TIMEOUT: Duration = Duration::from_secs(30);
const DEFAULT_PREFETCH_TIMEOUT: Duration = Duration::from_secs(60);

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

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EncryptionMetaPrefetchRequest {
    pub keyspace_id: u32,
    pub file_id: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EncryptionMetaPrefetchResponse {
    pub file_id: u64,
    pub data_key_id: u32,
    pub ready: bool,
}

#[derive(Debug)]
pub enum EncryptionSyncError {
    Canceled,
    Failed(String),
}

impl fmt::Display for EncryptionSyncError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            EncryptionSyncError::Canceled => write!(f, "canceled"),
            EncryptionSyncError::Failed(msg) => write!(f, "{}", msg),
        }
    }
}

impl StdError for EncryptionSyncError {}

impl EncryptionSyncError {
    fn failed(msg: impl Into<String>) -> Self {
        EncryptionSyncError::Failed(msg.into())
    }
}

pub struct KeyspaceRegionScanner {
    current_key: Vec<u8>,
    end_key: Vec<u8>,
    finished: bool,
}

impl KeyspaceRegionScanner {
    pub fn new(current_key: Vec<u8>, end_key: Vec<u8>) -> Self {
        Self {
            current_key,
            end_key,
            finished: false,
        }
    }

    pub fn for_keyspace(keyspace_id: u32) -> Self {
        let start_key = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
        let end_key = ApiV2::get_keyspace_end_by_id(keyspace_id);
        Self::new(
            Key::from_raw(&start_key).into_encoded(),
            Key::from_raw(&end_key).into_encoded(),
        )
    }

    pub fn next_region(
        &mut self,
        pd_client: &dyn PdClient,
    ) -> Result<Option<RegionInfo>, EncryptionSyncError> {
        if self.finished
            || self.current_key.is_empty()
            || self.current_key.as_slice() >= self.end_key.as_slice()
        {
            self.finished = true;
            return Ok(None);
        }

        let region_info = pd_client.get_region_info(&self.current_key).map_err(|e| {
            EncryptionSyncError::failed(format!("failed to get region info: {}", e))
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
            return Err(EncryptionSyncError::failed(format!(
                "region {} end key does not advance scan progress",
                region_id
            )));
        }

        self.current_key = region_end;
        Ok(Some(region_info))
    }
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
    timeout: Duration,
    cancel_rx: Option<watch::Receiver<bool>>,
) -> Result<EncryptionMetaSyncLatestResponse, EncryptionSyncError> {
    let req_body = EncryptionMetaSyncLatestRequest {
        keyspace_id,
        region_id,
        current_file_id,
        next_file_id,
    };
    let body_bytes = serde_json::to_vec(&req_body).map_err(|e| {
        EncryptionSyncError::failed(format!("failed to serialize sync-latest request: {}", e))
    })?;

    let mut store_id = leader_store_id;
    const MAX_ATTEMPTS: usize = 3;
    let mut cancel_rx = cancel_rx;

    for attempt in 0..MAX_ATTEMPTS {
        if let Some(rx) = cancel_rx.as_ref() {
            if *rx.borrow() {
                return Err(EncryptionSyncError::Canceled);
            }
        }

        let store = pd_client
            .get_store_async(store_id)
            .await
            .map_err(|e| EncryptionSyncError::failed(format!("get_store_async failed: {}", e)))?;

        let uri = build_store_uri(
            security_mgr,
            store.get_status_address(),
            "/encryption/sync-latest",
        )?;
        let req = Request::post(uri)
            .body(Body::from(body_bytes.clone()))
            .map_err(|e| EncryptionSyncError::failed(format!("failed to build request: {}", e)))?;

        let resp = match cancel_rx.as_mut() {
            Some(rx) => {
                if *rx.borrow() {
                    return Err(EncryptionSyncError::Canceled);
                }
                tokio::select! {
                    _ = rx.changed() => return Err(EncryptionSyncError::Canceled),
                    res = tokio::time::timeout(timeout, http_client.request(req)) => res,
                }
            }
            None => tokio::time::timeout(timeout, http_client.request(req)).await,
        }
        .map_err(|_| EncryptionSyncError::failed("request timeout"))?
        .map_err(|e| EncryptionSyncError::failed(format!("request failed: {}", e)))?;

        let status = resp.status();
        let body = hyper::body::to_bytes(resp.into_body()).await.map_err(|e| {
            EncryptionSyncError::failed(format!("failed to read response body: {}", e))
        })?;

        if status.is_success() {
            let resp: EncryptionMetaSyncLatestResponse =
                serde_json::from_slice(&body).map_err(|e| {
                    EncryptionSyncError::failed(format!(
                        "failed to parse sync-latest response: {}, body={}",
                        e,
                        String::from_utf8_lossy(&body)
                    ))
                })?;
            if resp.file_id != next_file_id {
                return Err(EncryptionSyncError::failed(format!(
                    "unexpected response file_id {} (expected {})",
                    resp.file_id, next_file_id
                )));
            }
            return Ok(resp);
        }

        if (status == StatusCode::CONFLICT || status == StatusCode::NOT_FOUND)
            && attempt + 1 < MAX_ATTEMPTS
        {
            if let Some(rx) = cancel_rx.as_ref() {
                if *rx.borrow() {
                    return Err(EncryptionSyncError::Canceled);
                }
            }

            let leader = pd_client
                .get_region_leader_by_id(region_id)
                .await
                .map_err(|e| {
                    EncryptionSyncError::failed(format!("get_region_leader_by_id failed: {}", e))
                })?;
            let Some((_region, peer)) = leader else {
                return Err(EncryptionSyncError::failed(format!(
                    "region {} not found in PD",
                    region_id
                )));
            };
            store_id = peer.get_store_id();
            continue;
        }

        let body_str = String::from_utf8_lossy(&body);
        if status == StatusCode::CONFLICT {
            return Err(EncryptionSyncError::failed(format!(
                "Conflict (leader may have changed): {}",
                body_str
            )));
        }

        return Err(EncryptionSyncError::failed(format!(
            "encryption/sync-latest failed ({}): {}",
            status, body_str
        )));
    }

    Err(EncryptionSyncError::failed("unreachable"))
}

fn build_store_uri(
    security_mgr: &SecurityManager,
    store_status_addr: &str,
    path: &str,
) -> Result<Uri, EncryptionSyncError> {
    let addr = normalize_addr(store_status_addr);
    let path = path.trim_start_matches('/');
    security_mgr
        .build_uri(format!("{}/{}", addr, path))
        .map_err(|e| EncryptionSyncError::failed(e.to_string()))
}

fn build_uri(
    security_mgr: &SecurityManager,
    addr: &str,
    path: &str,
) -> Result<Uri, EncryptionConfChangeError> {
    let addr = normalize_addr(addr);
    if addr.is_empty() {
        return Err(EncryptionConfChangeError::failed(
            "empty http address".to_owned(),
        ));
    }
    let path = path.trim_start_matches('/');
    security_mgr
        .build_uri(format!("{}/{}", addr, path))
        .map_err(|e| EncryptionConfChangeError::failed(e.to_string()))
}

fn normalize_addr(addr: &str) -> String {
    addr.trim_start_matches("http://")
        .trim_start_matches("https://")
        .trim_end_matches('/')
        .to_owned()
}

fn is_tiflash_store(store: &Store) -> bool {
    store.get_labels().iter().any(|l| {
        // including "tiflash" & "tiflash_compute"
        l.key.to_lowercase() == "engine" && l.value.to_lowercase().starts_with("tiflash")
    })
}

#[allow(dead_code)]
fn _assert_send_sync() {
    fn assert_sync_send<T: Send + Sync>() {}
    assert_sync_send::<EncryptionMetaSyncLatestRequest>();
    assert_sync_send::<EncryptionMetaSyncLatestResponse>();
    assert_sync_send::<EncryptionMetaPrefetchRequest>();
    assert_sync_send::<EncryptionMetaPrefetchResponse>();
}

const KEYSPACE_CONFIG_ENCRYPTION_META_CURRENT_FILE_ID: &str = "encryption_meta_current_file_id";
const KEYSPACE_CONFIG_ENCRYPTION_META_NEXT_FILE_ID: &str = "encryption_meta_next_file_id";
const KEYSPACE_CONFIG_ENCRYPTION_META_JOB_OWNER_STORE_ID: &str =
    "encryption_meta_job_owner_store_id";
const KEYSPACE_CONFIG_ENCRYPTION_META_PREFETCH_KMS: &str = "encryption_meta_prefetch_kms";
const KEYSPACE_CONFIG_ENCRYPTION_DATA_KEY_ROTATION: &str = "encryption_data_key_rotation";
const KEYSPACE_CONFIG_ENCRYPTION: &str = "encryption";

#[derive(Clone, Debug)]
pub enum OwnerCheckMode {
    Disabled,
    Enforced { owner_store_id: u64 },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StartRolloutJobRequest {
    pub keyspace_id: u32,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CancelRolloutJobRequest {
    pub keyspace_id: u32,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StartRolloutJobResponse {
    pub keyspace_id: u32,
    pub started: bool,
    pub running: bool,
    pub current_file_id: u64,
    pub next_file_id: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CancelRolloutJobResponse {
    pub keyspace_id: u32,
    pub canceled: bool,
}

#[derive(Clone, Debug)]
pub struct GenMetaRequest {
    pub keyspace_id: u32,
    pub mode: EncryptionMetaGenMode,
}

#[derive(Clone, Debug)]
pub struct GenMetaResult {
    pub keyspace_id: u32,
    pub pd_before: PdEncryptionMetaState,
    pub pd_after: PdEncryptionMetaState,
    pub owner_store_id: Option<u64>,
    pub gen_meta: EncryptionMetaGenResponse,
    pub pd_updated: bool,
}

#[derive(Debug)]
struct GenMetaTarget {
    region_id: u64,
    store_status_addr: String,
    owner_store_id: u64,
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
    ChangeCmek {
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

#[derive(Clone, Copy, Debug, Default, Serialize)]
pub struct RolloutJobSummary {
    pub regions_success: u64,
    pub regions_failed: u64,
}

#[derive(Debug, Clone)]
pub enum EncryptionConfChangeError {
    Canceled,
    WrongOwner {
        expected_owner_store_id: u64,
        pd_owner_store_id: u64,
    },
    KeyspaceNotEnabled {
        keyspace_id: u32,
        state: kvproto::keyspacepb::KeyspaceState,
    },
    KeyspaceNotFound {
        keyspace_id: u32,
        got_keyspace_id: Option<u32>,
    },
    Failed(String),
}

impl fmt::Display for EncryptionConfChangeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            EncryptionConfChangeError::Canceled => write!(f, "canceled"),
            EncryptionConfChangeError::WrongOwner {
                expected_owner_store_id,
                pd_owner_store_id,
            } => write!(
                f,
                "wrong owner: expected store_id {}, PD has store_id {}",
                expected_owner_store_id, pd_owner_store_id
            ),
            EncryptionConfChangeError::KeyspaceNotEnabled { keyspace_id, state } => {
                write!(f, "keyspace {} is not enabled (state {:?})", keyspace_id, state)
            }
            EncryptionConfChangeError::KeyspaceNotFound {
                keyspace_id,
                got_keyspace_id,
            } => match got_keyspace_id {
                Some(got) => write!(
                    f,
                    "keyspace {} not found (got {} from PD)",
                    keyspace_id, got
                ),
                None => write!(f, "keyspace {} not found", keyspace_id),
            },
            EncryptionConfChangeError::Failed(msg) => write!(f, "{}", msg),
        }
    }
}

impl StdError for EncryptionConfChangeError {}

impl EncryptionConfChangeError {
    fn failed(msg: impl Into<String>) -> Self {
        EncryptionConfChangeError::Failed(msg.into())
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
    pub encryption_data_key_rotation: Option<Duration>,
    pub meta_state: PdEncryptionMetaState,
    pub encryption_meta_job_owner_store_id: Option<u64>,
}

#[derive(Clone, Debug)]
struct PDEncryptionJobState {
    meta_state: PdEncryptionMetaState,
    owner_store_id: Option<u64>,
    prefetch_kms: bool,
}

#[derive(Clone, Debug)]
enum JobStatus {
    Running,
    Finished(Result<RolloutJobSummary, EncryptionConfChangeError>),
}

struct RunningJob {
    cancel_tx: watch::Sender<bool>,
    status_rx: watch::Receiver<JobStatus>,
}

pub struct StartRolloutJobResult {
    pub response: StartRolloutJobResponse,
    pub handle: Option<RolloutJobHandle>,
}

pub struct RolloutJobHandle {
    status_rx: watch::Receiver<JobStatus>,
}

impl RolloutJobHandle {
    pub async fn wait(self) -> Result<RolloutJobSummary, EncryptionConfChangeError> {
        wait_job_finished(self.status_rx).await
    }
}

#[derive(Clone)]
pub struct EncryptionConfChangeManager {
    inner: Arc<EncryptionConfChangeManagerInner>,
}

struct EncryptionConfChangeManagerInner {
    owner_check: OwnerCheckMode,
    pd_client: Arc<dyn PdClient>,
    jobs: Mutex<HashMap<u32, RunningJob>>,
}

impl EncryptionConfChangeManager {
    pub fn new(pd_client: Arc<dyn PdClient>, owner_check: OwnerCheckMode) -> Self {
        Self {
            inner: Arc::new(EncryptionConfChangeManagerInner {
                owner_check,
                pd_client,
                jobs: Mutex::new(HashMap::new()),
            }),
        }
    }

    pub fn load_keyspace_encryption_status_from_pd(
        &self,
        keyspace_id: u32,
    ) -> Result<PdKeyspaceEncryptionStatus, EncryptionConfChangeError> {
        let meta = self.load_keyspace_meta_from_pd(keyspace_id)?;
        let config = meta.get_config();

        let current_file_id =
            parse_keyspace_config_u64(config, KEYSPACE_CONFIG_ENCRYPTION_META_CURRENT_FILE_ID)?
                .unwrap_or(0);
        let next_file_id =
            parse_keyspace_config_u64(config, KEYSPACE_CONFIG_ENCRYPTION_META_NEXT_FILE_ID)?
                .unwrap_or(0);
        if next_file_id != 0 && next_file_id <= current_file_id {
            return Err(EncryptionConfChangeError::failed(format!(
                "invalid encryption meta file id state in PD keyspace config: current_file_id={}, next_file_id={}",
                current_file_id, next_file_id
            )));
        }

        let encryption_config = config
            .get(KEYSPACE_CONFIG_ENCRYPTION)
            .and_then(|s| serde_json::from_str::<KeyspaceEncryptionConfig>(s).ok());

        let encryption_data_key_rotation =
            parse_keyspace_config_duration(config, KEYSPACE_CONFIG_ENCRYPTION_DATA_KEY_ROTATION)?;

        Ok(PdKeyspaceEncryptionStatus {
            keyspace_id: meta.get_id(),
            keyspace_name: meta.get_name().to_owned(),
            encryption_config,
            encryption_data_key_rotation,
            meta_state: PdEncryptionMetaState {
                current_file_id,
                next_file_id,
            },
            encryption_meta_job_owner_store_id: parse_keyspace_config_u64(
                config,
                KEYSPACE_CONFIG_ENCRYPTION_META_JOB_OWNER_STORE_ID,
            )?
            .filter(|id| *id != 0),
        })
    }

    pub async fn handle_start_rollout_job(
        &self,
        req: StartRolloutJobRequest,
    ) -> Result<StartRolloutJobResult, EncryptionConfChangeError> {
        let keyspace_id = req.keyspace_id;

        let job_state = self.load_encryption_job_state_from_pd(keyspace_id)?;
        let meta_state = job_state.meta_state;

        if meta_state.next_file_id == 0 {
            return Ok(StartRolloutJobResult {
                response: StartRolloutJobResponse {
                    keyspace_id,
                    started: false,
                    running: false,
                    current_file_id: meta_state.current_file_id,
                    next_file_id: meta_state.next_file_id,
                    note: Some("no_pending_conf_change".to_owned()),
                },
                handle: None,
            });
        }

        self.check_owner(&job_state)?;

        {
            let job_guard = self.inner.jobs.lock().unwrap();
            if job_guard.contains_key(&keyspace_id) {
                return Ok(StartRolloutJobResult {
                    response: StartRolloutJobResponse {
                        keyspace_id,
                        started: false,
                        running: true,
                        current_file_id: meta_state.current_file_id,
                        next_file_id: meta_state.next_file_id,
                        note: Some("already_running".to_owned()),
                    },
                    handle: None,
                });
            }
        }

        let (cancel_tx, cancel_rx) = watch::channel(false);
        let (status_tx, status_rx) = watch::channel::<JobStatus>(JobStatus::Running);
        let handle = RolloutJobHandle {
            status_rx: status_rx.clone(),
        };

        {
            let mut job_guard = self.inner.jobs.lock().unwrap();
            if job_guard.contains_key(&keyspace_id) {
                return Ok(StartRolloutJobResult {
                    response: StartRolloutJobResponse {
                        keyspace_id,
                        started: false,
                        running: true,
                        current_file_id: meta_state.current_file_id,
                        next_file_id: meta_state.next_file_id,
                        note: Some("already_running".to_owned()),
                    },
                    handle: None,
                });
            }
            job_guard.insert(
                keyspace_id,
                RunningJob {
                    cancel_tx,
                    status_rx,
                },
            );
        }

        let mgr = self.clone();
        tokio::spawn(async move {
            let job_start = Instant::now();
            let outcome = mgr
                .run_rollout_job(keyspace_id, meta_state, cancel_rx)
                .await;
            let elapsed = job_start.elapsed();

            match &outcome {
                Ok(summary) => {
                    info!(
                        "[CMEK] encryption conf-change job finished: keyspace_id={}, regions_success={}, regions_failed={}, elapsed_ms={}",
                        keyspace_id,
                        summary.regions_success,
                        summary.regions_failed,
                        elapsed.as_millis() as u64
                    );
                }
                Err(EncryptionConfChangeError::Canceled) => {
                    info!(
                        "[CMEK] encryption conf-change job canceled: keyspace_id={}, elapsed_ms={}",
                        keyspace_id,
                        elapsed.as_millis() as u64
                    );
                }
                Err(e) => {
                    error!(
                        "[CMEK] encryption conf-change job failed: keyspace_id={}, elapsed_ms={}, err={}",
                        keyspace_id,
                        elapsed.as_millis() as u64,
                        e
                    );
                }
            }

            let _ = status_tx.send(JobStatus::Finished(outcome));
            mgr.remove_job(keyspace_id);
        });

        Ok(StartRolloutJobResult {
            response: StartRolloutJobResponse {
                keyspace_id,
                started: true,
                running: true,
                current_file_id: meta_state.current_file_id,
                next_file_id: meta_state.next_file_id,
                note: None,
            },
            handle: Some(handle),
        })
    }

    pub async fn handle_cancel_rollout_job(
        &self,
        req: CancelRolloutJobRequest,
    ) -> Result<CancelRolloutJobResponse, EncryptionConfChangeError> {
        let keyspace_id = req.keyspace_id;
        let status_rx = {
            let job_guard = self.inner.jobs.lock().unwrap();
            let Some(job) = job_guard.get(&keyspace_id) else {
                return Ok(CancelRolloutJobResponse {
                    keyspace_id,
                    canceled: false,
                });
            };
            let _ = job.cancel_tx.send(true);
            job.status_rx.clone()
        };

        let _ = wait_job_finished(status_rx).await;
        self.remove_job(keyspace_id);

        Ok(CancelRolloutJobResponse {
            keyspace_id,
            canceled: true,
        })
    }

    pub async fn start_rollout_job_on_owner(
        &self,
        keyspace_id: u32,
    ) -> Result<StartRolloutJobResponse, EncryptionConfChangeError> {
        let job_state = self.load_encryption_job_state_from_pd(keyspace_id)?;
        let expected_state = job_state.meta_state;
        if expected_state.next_file_id == 0 {
            return Ok(StartRolloutJobResponse {
                keyspace_id,
                started: false,
                running: false,
                current_file_id: expected_state.current_file_id,
                next_file_id: expected_state.next_file_id,
                note: Some("no_pending_conf_change".to_owned()),
            });
        }

        let owner_store_id = job_state.owner_store_id.unwrap_or(0);
        if owner_store_id == 0 {
            return Err(EncryptionConfChangeError::failed(format!(
                "PD keyspace config missing {}",
                KEYSPACE_CONFIG_ENCRYPTION_META_JOB_OWNER_STORE_ID
            )));
        }

        let pd_client = self.inner.pd_client.clone();
        let security_mgr = pd_client.get_security_mgr();
        let http_client = security_mgr
            .http_client(hyper::Client::builder())
            .map_err(|e| {
                EncryptionConfChangeError::failed(format!("failed to build http client: {}", e))
            })?;

        let store = pd_client
            .get_store_async(owner_store_id)
            .await
            .map_err(|e| {
                EncryptionConfChangeError::failed(format!(
                    "get_store_async failed: store_id={}, err={}",
                    owner_store_id, e
                ))
            })?;
        let store_status_addr = store.get_status_address();
        if store_status_addr.is_empty() {
            return Err(EncryptionConfChangeError::failed(format!(
                "store {} has empty status address",
                owner_store_id
            )));
        }

        let uri = build_uri(
            security_mgr.as_ref(),
            store_status_addr,
            "/encryption/start_rollout_job",
        )?;
        let req_body = StartRolloutJobRequest { keyspace_id };
        let body_bytes = serde_json::to_vec(&req_body).map_err(|e| {
            EncryptionConfChangeError::failed(format!(
                "failed to serialize start-rollout request: {}",
                e
            ))
        })?;
        let req = Request::post(uri)
            .header(hyper::header::CONTENT_TYPE, "application/json")
            .body(Body::from(body_bytes))
            .map_err(|e| {
                EncryptionConfChangeError::failed(format!("failed to build request: {}", e))
            })?;

        let resp = tokio::time::timeout(
            DEFAULT_REMOTE_START_ROLLOUT_TIMEOUT,
            http_client.request(req),
        )
        .await
        .map_err(|_| EncryptionConfChangeError::failed("request timeout".to_owned()))?
        .map_err(|e| EncryptionConfChangeError::failed(format!("request failed: {}", e)))?;
        let status = resp.status();
        let body = hyper::body::to_bytes(resp.into_body()).await.map_err(|e| {
            EncryptionConfChangeError::failed(format!("failed to read response body: {}", e))
        })?;

        if !status.is_success() {
            return Err(EncryptionConfChangeError::failed(format!(
                "encryption/start_rollout_job failed ({}): {}",
                status,
                String::from_utf8_lossy(&body)
            )));
        }

        let start_resp: StartRolloutJobResponse = serde_json::from_slice(&body).map_err(|e| {
            EncryptionConfChangeError::failed(format!(
                "failed to parse start-rollout response: {}, body={}",
                e,
                String::from_utf8_lossy(&body)
            ))
        })?;

        Ok(start_resp)
    }

    fn load_pd_state_for_gen_meta(
        &self,
        keyspace_id: u32,
        mode: &EncryptionMetaGenMode,
    ) -> Result<PdEncryptionMetaState, EncryptionConfChangeError> {
        let before_job_state = self.load_encryption_job_state_from_pd(keyspace_id)?;
        let pd_before = before_job_state.meta_state;
        if pd_before.next_file_id != 0 {
            return Err(EncryptionConfChangeError::failed(format!(
                "keyspace {} already has a pending conf change: current_file_id={}, next_file_id={}",
                keyspace_id, pd_before.current_file_id, pd_before.next_file_id
            )));
        }

        if matches!(
            mode,
            EncryptionMetaGenMode::RotateDataKey { .. } | EncryptionMetaGenMode::ChangeCmek { .. }
        ) && pd_before.current_file_id == 0
        {
            return Err(EncryptionConfChangeError::failed(format!(
                "keyspace {} has no current encryption meta (PD current_file_id=0); use enable-cmek first",
                keyspace_id
            )));
        }

        Ok(pd_before)
    }

    fn build_pd_http_client(
        &self,
    ) -> Result<(Arc<dyn PdClient>, Arc<SecurityManager>, HttpClient), EncryptionConfChangeError>
    {
        let pd_client = self.inner.pd_client.clone();
        let security_mgr = pd_client.get_security_mgr();
        let http_client = security_mgr
            .http_client(hyper::Client::builder())
            .map_err(|e| {
                EncryptionConfChangeError::failed(format!("failed to build http client: {}", e))
            })?;
        Ok((pd_client, security_mgr, http_client))
    }

    async fn resolve_gen_meta_target(
        &self,
        pd_client: &dyn PdClient,
        keyspace_id: u32,
    ) -> Result<GenMetaTarget, EncryptionConfChangeError> {
        let ks_start_key = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
        let encoded_start_key = Key::from_raw(&ks_start_key).into_encoded();
        let first_region_info = pd_client.get_region_info(&encoded_start_key).map_err(|e| {
            EncryptionConfChangeError::failed(format!("failed to get first region: {}", e))
        })?;
        let region_id = first_region_info.region.get_id();
        let leader = first_region_info.leader.as_ref().ok_or_else(|| {
            EncryptionConfChangeError::failed(format!(
                "no leader found for first region {}",
                region_id
            ))
        })?;
        let leader_store_id = leader.get_store_id();
        let leader_store = pd_client
            .get_store_async(leader_store_id)
            .await
            .map_err(|e| {
                EncryptionConfChangeError::failed(format!("get_store_async failed: {}", e))
            })?;

        let store_status_addr = leader_store.get_status_address().to_owned();
        if store_status_addr.is_empty() {
            return Err(EncryptionConfChangeError::failed(format!(
                "store {} has empty status address",
                leader_store_id
            )));
        }

        Ok(GenMetaTarget {
            region_id,
            store_status_addr,
            owner_store_id: leader_store_id,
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
        let gen_req = EncryptionMetaGenRequest {
            keyspace_id,
            region_id,
            mode: mode.clone(),
        };
        let body_bytes = serde_json::to_vec(&gen_req).map_err(|e| {
            EncryptionConfChangeError::failed(format!(
                "failed to serialize gen-meta request: {}",
                e
            ))
        })?;
        let uri = build_uri(security_mgr, store_status_addr, "/encryption/gen-meta")?;
        let http_req = Request::post(uri)
            .header(hyper::header::CONTENT_TYPE, "application/json")
            .body(Body::from(body_bytes))
            .map_err(|e| {
                EncryptionConfChangeError::failed(format!("failed to build request: {}", e))
            })?;

        let resp = http_client
            .request(http_req)
            .await
            .map_err(|e| EncryptionConfChangeError::failed(format!("request failed: {}", e)))?;
        let status = resp.status();
        let body = hyper::body::to_bytes(resp.into_body()).await.map_err(|e| {
            EncryptionConfChangeError::failed(format!("failed to read response body: {}", e))
        })?;
        if !status.is_success() {
            return Err(EncryptionConfChangeError::failed(format!(
                "encryption/gen-meta failed ({}): {}",
                status,
                String::from_utf8_lossy(&body)
            )));
        }

        serde_json::from_slice(&body).map_err(|e| {
            EncryptionConfChangeError::failed(format!(
                "failed to parse gen-meta response: {}, body={}",
                e,
                String::from_utf8_lossy(&body)
            ))
        })
    }

    async fn apply_gen_meta_to_pd(
        &self,
        keyspace_id: u32,
        pd_before: PdEncryptionMetaState,
        owner_store_id: u64,
        mode: &EncryptionMetaGenMode,
        gen_resp: EncryptionMetaGenResponse,
    ) -> Result<GenMetaResult, EncryptionConfChangeError> {
        if gen_resp.file_id == 0 {
            return Err(EncryptionConfChangeError::failed(
                "invalid generated file_id=0".to_owned(),
            ));
        }

        if gen_resp.new_data_key_generated == Some(false) {
            if gen_resp.file_id != pd_before.current_file_id {
                return Err(EncryptionConfChangeError::failed(format!(
                    "unexpected generated file_id={} when rotation is skipped; expected current_file_id={}",
                    gen_resp.file_id, pd_before.current_file_id
                )));
            }

            return Ok(GenMetaResult {
                keyspace_id,
                pd_before,
                pd_after: pd_before,
                owner_store_id: None,
                gen_meta: gen_resp,
                pd_updated: false,
            });
        }

        if gen_resp.file_id <= pd_before.current_file_id {
            return Err(EncryptionConfChangeError::failed(format!(
                "invalid generated file_id={}: must be greater than PD current_file_id={}",
                gen_resp.file_id, pd_before.current_file_id
            )));
        }

        let target_state = PdEncryptionMetaState {
            current_file_id: pd_before.current_file_id,
            next_file_id: gen_resp.file_id,
        };

        let current_check = self
            .load_encryption_job_state_from_pd(keyspace_id)?
            .meta_state;
        if current_check != pd_before {
            return Err(EncryptionConfChangeError::failed(format!(
                "PD keyspace config changed concurrently: expected current_file_id={}, next_file_id={}, actual current_file_id={}, next_file_id={}",
                pd_before.current_file_id,
                pd_before.next_file_id,
                current_check.current_file_id,
                current_check.next_file_id
            )));
        }

        let mut config = HashMap::new();
        config.insert(
            KEYSPACE_CONFIG_ENCRYPTION_META_CURRENT_FILE_ID.to_owned(),
            Some(target_state.current_file_id.to_string()),
        );
        config.insert(
            KEYSPACE_CONFIG_ENCRYPTION_META_NEXT_FILE_ID.to_owned(),
            Some(target_state.next_file_id.to_string()),
        );
        config.insert(
            KEYSPACE_CONFIG_ENCRYPTION_META_JOB_OWNER_STORE_ID.to_owned(),
            Some(owner_store_id.to_string()),
        );

        match mode {
            EncryptionMetaGenMode::EnableCmek {
                cmek_id,
                vendor,
                region,
                endpoint,
            }
            | EncryptionMetaGenMode::ChangeCmek {
                cmek_id,
                vendor,
                region,
                endpoint,
            } => {
                let encryption_cfg = KeyspaceEncryptionConfig {
                    enabled: true,
                    cmek_id: Some(cmek_id.to_owned()),
                    vendor: Some(vendor.to_owned()),
                    region: region.clone(),
                    endpoint: endpoint.clone(),
                    ..Default::default()
                };
                let encryption_json = serde_json::to_string(&encryption_cfg).map_err(|e| {
                    EncryptionConfChangeError::failed(format!(
                        "failed to serialize encryption config: {}",
                        e
                    ))
                })?;
                config.insert(KEYSPACE_CONFIG_ENCRYPTION.to_owned(), Some(encryption_json));
                // Prefetch KMS master key on all stores during rollout. This is only
                // needed when the KMS master key may change (enable/change-cmek).
                config.insert(
                    KEYSPACE_CONFIG_ENCRYPTION_META_PREFETCH_KMS.to_owned(),
                    Some("1".to_owned()),
                );
            }
            EncryptionMetaGenMode::RotateDataKey { .. } => {
                // Data-key rotation doesn't require KMS prefetch because the master
                // key doesn't change.
                config.insert(
                    KEYSPACE_CONFIG_ENCRYPTION_META_PREFETCH_KMS.to_owned(),
                    None,
                );
            }
        }

        let pd_client = self.inner.pd_client.clone();
        pd_client
            .patch_keyspace_config(keyspace_id, config)
            .await
            .map_err(|e| {
                EncryptionConfChangeError::failed(format!("patch_keyspace_config failed: {}", e))
            })?;

        let after_job_state = self.load_encryption_job_state_from_pd(keyspace_id)?;
        if after_job_state.meta_state != target_state {
            return Err(EncryptionConfChangeError::failed(format!(
                "PD keyspace config verification failed after update: expected current_file_id={}, next_file_id={}, actual current_file_id={}, next_file_id={}",
                target_state.current_file_id,
                target_state.next_file_id,
                after_job_state.meta_state.current_file_id,
                after_job_state.meta_state.next_file_id
            )));
        }
        let after_owner_store_id = after_job_state.owner_store_id.unwrap_or(0);
        if after_owner_store_id != owner_store_id {
            return Err(EncryptionConfChangeError::failed(format!(
                "PD keyspace config verification failed after update: expected owner_store_id={}, actual owner_store_id={}",
                owner_store_id, after_owner_store_id
            )));
        }

        Ok(GenMetaResult {
            keyspace_id,
            pd_before,
            pd_after: after_job_state.meta_state,
            owner_store_id: Some(owner_store_id),
            gen_meta: gen_resp,
            pd_updated: true,
        })
    }

    pub async fn handle_gen_meta(
        &self,
        req: GenMetaRequest,
    ) -> Result<GenMetaResult, EncryptionConfChangeError> {
        let GenMetaRequest { keyspace_id, mode } = req;

        let pd_before = self.load_pd_state_for_gen_meta(keyspace_id, &mode)?;

        let (pd_client, security_mgr, http_client) = self.build_pd_http_client()?;
        let target = self
            .resolve_gen_meta_target(pd_client.as_ref(), keyspace_id)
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

        self.apply_gen_meta_to_pd(
            keyspace_id,
            pd_before,
            target.owner_store_id,
            &mode,
            gen_resp,
        )
        .await
    }

    fn remove_job(&self, keyspace_id: u32) {
        let mut job_guard = self.inner.jobs.lock().unwrap();
        job_guard.remove(&keyspace_id);
    }

    fn check_owner(
        &self,
        job_state: &PDEncryptionJobState,
    ) -> Result<(), EncryptionConfChangeError> {
        let OwnerCheckMode::Enforced { owner_store_id } = &self.inner.owner_check else {
            return Ok(());
        };

        let Some(pd_owner_store_id) = job_state.owner_store_id else {
            return Ok(());
        };
        if pd_owner_store_id == 0 || pd_owner_store_id == *owner_store_id {
            return Ok(());
        }

        Err(EncryptionConfChangeError::WrongOwner {
            expected_owner_store_id: *owner_store_id,
            pd_owner_store_id,
        })
    }

    fn load_encryption_job_state_from_pd(
        &self,
        keyspace_id: u32,
    ) -> Result<PDEncryptionJobState, EncryptionConfChangeError> {
        let meta = self.load_keyspace_meta_from_pd(keyspace_id)?;

        let config = meta.get_config();
        let current_file_id =
            parse_keyspace_config_u64(config, KEYSPACE_CONFIG_ENCRYPTION_META_CURRENT_FILE_ID)?
                .unwrap_or(0);
        let next_file_id =
            parse_keyspace_config_u64(config, KEYSPACE_CONFIG_ENCRYPTION_META_NEXT_FILE_ID)?
                .unwrap_or(0);
        if next_file_id != 0 && next_file_id <= current_file_id {
            return Err(EncryptionConfChangeError::failed(format!(
                "invalid encryption meta file id state in PD keyspace config: current_file_id={}, next_file_id={}",
                current_file_id, next_file_id
            )));
        }

        Ok(PDEncryptionJobState {
            meta_state: PdEncryptionMetaState {
                current_file_id,
                next_file_id,
            },
            owner_store_id: parse_keyspace_config_u64(
                config,
                KEYSPACE_CONFIG_ENCRYPTION_META_JOB_OWNER_STORE_ID,
            )?
            .filter(|id| *id != 0),
            prefetch_kms: parse_keyspace_config_u64(
                config,
                KEYSPACE_CONFIG_ENCRYPTION_META_PREFETCH_KMS,
            )?
            .unwrap_or(0)
                != 0,
        })
    }

    fn load_keyspace_meta_from_pd(
        &self,
        keyspace_id: u32,
    ) -> Result<kvproto::keyspacepb::KeyspaceMeta, EncryptionConfChangeError> {
        let mut metas = self
            .inner
            .pd_client
            .get_all_keyspaces(Some(keyspace_id), Some(1))
            .map_err(|e| {
                EncryptionConfChangeError::failed(format!("get_all_keyspaces failed: {}", e))
            })?;
        let meta = metas
            .pop()
            .ok_or_else(|| EncryptionConfChangeError::KeyspaceNotFound {
                keyspace_id,
                got_keyspace_id: None,
            })?;
        if meta.get_id() != keyspace_id {
            return Err(EncryptionConfChangeError::KeyspaceNotFound {
                keyspace_id,
                got_keyspace_id: Some(meta.get_id()),
            });
        }
        if meta.get_state() != kvproto::keyspacepb::KeyspaceState::Enabled {
            return Err(EncryptionConfChangeError::KeyspaceNotEnabled {
                keyspace_id,
                state: meta.get_state(),
            });
        }
        Ok(meta)
    }

    async fn run_rollout_job(
        &self,
        keyspace_id: u32,
        meta_state: PdEncryptionMetaState,
        cancel_rx: watch::Receiver<bool>,
    ) -> Result<RolloutJobSummary, EncryptionConfChangeError> {
        if *cancel_rx.borrow() {
            return Err(EncryptionConfChangeError::Canceled);
        }

        let job_state = self.load_encryption_job_state_from_pd(keyspace_id)?;
        if job_state.meta_state != meta_state {
            return Err(EncryptionConfChangeError::failed(format!(
                "PD keyspace config changed concurrently: expected current_file_id={}, next_file_id={}, actual current_file_id={}, next_file_id={}",
                meta_state.current_file_id,
                meta_state.next_file_id,
                job_state.meta_state.current_file_id,
                job_state.meta_state.next_file_id
            )));
        }
        if meta_state.next_file_id == 0 {
            return Ok(RolloutJobSummary::default());
        }

        let pd_client = self.inner.pd_client.clone();
        let security_mgr = pd_client.get_security_mgr();
        let http_client = security_mgr
            .http_client(hyper::Client::builder())
            .map_err(|e| {
                EncryptionConfChangeError::failed(format!("failed to build http client: {}", e))
            })?;

        let current_file_id = meta_state.current_file_id;
        let next_file_id = meta_state.next_file_id;

        if job_state.prefetch_kms {
            info!(
                "[CMEK] encryption conf-change job prefetch start: keyspace_id={}, file_id={}",
                keyspace_id, next_file_id
            );
            let prefetch_start = Instant::now();
            self.prefetch_encryption_meta_on_all_stores(
                pd_client.as_ref(),
                security_mgr.as_ref(),
                &http_client,
                keyspace_id,
                next_file_id,
                &cancel_rx,
            )
            .await?;
            info!(
                "[CMEK] encryption conf-change job prefetch finished: keyspace_id={}, file_id={}, elapsed_ms={}",
                keyspace_id,
                next_file_id,
                prefetch_start.elapsed().as_millis() as u64
            );
        }

        let mut summary = RolloutJobSummary::default();
        let mut first_failure: Option<(u64, String)> = None;
        let mut scanner = KeyspaceRegionScanner::for_keyspace(keyspace_id);
        let sync_start = Instant::now();
        let mut regions_total: u64 = 0;

        while let Some(region_info) = scanner
            .next_region(pd_client.as_ref())
            .map_err(|e| EncryptionConfChangeError::failed(e.to_string()))?
        {
            regions_total += 1;
            if *cancel_rx.borrow() {
                return Err(EncryptionConfChangeError::Canceled);
            }

            let region_id = region_info.region.get_id();
            let leader = match region_info.leader.as_ref() {
                Some(leader) => leader,
                None => {
                    summary.regions_failed += 1;
                    if first_failure.is_none() {
                        first_failure = Some((region_id, "no leader in PD region info".to_owned()));
                    }
                    continue;
                }
            };

            match sync_region_encryption_meta(
                pd_client.as_ref(),
                security_mgr.as_ref(),
                &http_client,
                keyspace_id,
                region_id,
                leader.get_store_id(),
                current_file_id,
                next_file_id,
                DEFAULT_SYNC_LATEST_TIMEOUT,
                Some(cancel_rx.clone()),
            )
            .await
            {
                Ok(_) => summary.regions_success += 1,
                Err(EncryptionSyncError::Canceled) => {
                    return Err(EncryptionConfChangeError::Canceled);
                }
                Err(EncryptionSyncError::Failed(msg)) => {
                    summary.regions_failed += 1;
                    if first_failure.is_none() {
                        first_failure = Some((region_id, msg));
                    }
                }
            }
        }
        info!(
            "[CMEK] encryption conf-change job sync finished: keyspace_id={}, current_file_id={}, next_file_id={}, regions_total={}, regions_success={}, regions_failed={}, elapsed_ms={}",
            keyspace_id,
            current_file_id,
            next_file_id,
            regions_total,
            summary.regions_success,
            summary.regions_failed,
            sync_start.elapsed().as_millis() as u64
        );

        if *cancel_rx.borrow() {
            return Err(EncryptionConfChangeError::Canceled);
        }

        if summary.regions_failed > 0 {
            let detail = first_failure
                .map(|(region_id, msg)| {
                    format!(" (first failure: region_id={}, err={})", region_id, msg)
                })
                .unwrap_or_default();
            return Err(EncryptionConfChangeError::failed(format!(
                "{} regions failed to sync{}",
                summary.regions_failed, detail
            )));
        }

        let final_check = self.load_encryption_job_state_from_pd(keyspace_id)?;
        if final_check.meta_state != meta_state {
            return Err(EncryptionConfChangeError::failed(format!(
                "PD keyspace config changed concurrently before finalize: expected current_file_id={}, next_file_id={}, actual current_file_id={}, next_file_id={}",
                meta_state.current_file_id,
                meta_state.next_file_id,
                final_check.meta_state.current_file_id,
                final_check.meta_state.next_file_id
            )));
        }

        let mut config = HashMap::new();
        config.insert(
            KEYSPACE_CONFIG_ENCRYPTION_META_CURRENT_FILE_ID.to_owned(),
            Some(next_file_id.to_string()),
        );
        config.insert(
            KEYSPACE_CONFIG_ENCRYPTION_META_NEXT_FILE_ID.to_owned(),
            None,
        );
        config.insert(
            KEYSPACE_CONFIG_ENCRYPTION_META_JOB_OWNER_STORE_ID.to_owned(),
            None,
        );
        config.insert(
            KEYSPACE_CONFIG_ENCRYPTION_META_PREFETCH_KMS.to_owned(),
            None,
        );

        pd_client
            .patch_keyspace_config(keyspace_id, config)
            .await
            .map_err(|e| {
                EncryptionConfChangeError::failed(format!("patch_keyspace_config failed: {}", e))
            })?;

        let final_state = self
            .load_encryption_job_state_from_pd(keyspace_id)?
            .meta_state;
        if final_state.current_file_id != next_file_id || final_state.next_file_id != 0 {
            return Err(EncryptionConfChangeError::failed(format!(
                "PD keyspace config verification failed after finalize: expected current_file_id={}, next_file_id=0, actual current_file_id={}, next_file_id={}",
                next_file_id, final_state.current_file_id, final_state.next_file_id
            )));
        }
        Ok(summary)
    }

    async fn prefetch_encryption_meta_on_all_stores(
        &self,
        pd_client: &dyn PdClient,
        security_mgr: &SecurityManager,
        http_client: &HttpClient,
        keyspace_id: u32,
        file_id: u64,
        cancel_rx: &watch::Receiver<bool>,
    ) -> Result<(), EncryptionConfChangeError> {
        if file_id == 0 {
            return Ok(());
        }

        let stores = pd_client.get_all_stores(true).map_err(|e| {
            EncryptionConfChangeError::failed(format!("get_all_stores failed: {}", e))
        })?;
        for store in stores.into_iter().filter(|s| !is_tiflash_store(s)) {
            if *cancel_rx.borrow() {
                return Err(EncryptionConfChangeError::Canceled);
            }

            let store_id = store.get_id();
            let store_status_addr = store.get_status_address();
            if store_status_addr.is_empty() {
                return Err(EncryptionConfChangeError::failed(format!(
                    "store {} has empty status address",
                    store_id
                )));
            }

            let uri = build_uri(security_mgr, store_status_addr, "/encryption/prefetch-kms")?;
            let req_body = EncryptionMetaPrefetchRequest {
                keyspace_id,
                file_id,
            };
            let body_bytes = serde_json::to_vec(&req_body).map_err(|e| {
                EncryptionConfChangeError::failed(format!(
                    "failed to serialize prefetch request: {}",
                    e
                ))
            })?;
            let req = Request::post(uri)
                .header(hyper::header::CONTENT_TYPE, "application/json")
                .body(Body::from(body_bytes))
                .map_err(|e| {
                    EncryptionConfChangeError::failed(format!("failed to build request: {}", e))
                })?;

            let resp = tokio::time::timeout(DEFAULT_PREFETCH_TIMEOUT, http_client.request(req))
                .await
                .map_err(|_| EncryptionConfChangeError::failed("request timeout".to_owned()))?
                .map_err(|e| EncryptionConfChangeError::failed(format!("request failed: {}", e)))?;
            let status = resp.status();
            let body = hyper::body::to_bytes(resp.into_body()).await.map_err(|e| {
                EncryptionConfChangeError::failed(format!("failed to read response body: {}", e))
            })?;

            if !status.is_success() {
                return Err(EncryptionConfChangeError::failed(format!(
                    "encryption/prefetch-kms failed: store_id={}, status={}, body={}",
                    store_id,
                    status,
                    String::from_utf8_lossy(&body)
                )));
            }

            let prefetch_resp: EncryptionMetaPrefetchResponse = serde_json::from_slice(&body)
                .map_err(|e| {
                    EncryptionConfChangeError::failed(format!(
                        "failed to parse prefetch response: {}, body={}",
                        e,
                        String::from_utf8_lossy(&body)
                    ))
                })?;
            if prefetch_resp.file_id != file_id {
                return Err(EncryptionConfChangeError::failed(format!(
                    "prefetch response file_id mismatch: store_id={}, got={}, expected={}",
                    store_id, prefetch_resp.file_id, file_id
                )));
            }
            if !prefetch_resp.ready {
                return Err(EncryptionConfChangeError::failed(format!(
                    "prefetch not ready: store_id={}, file_id={}",
                    store_id, file_id
                )));
            }
        }

        Ok(())
    }
}

async fn wait_job_finished(
    mut status_rx: watch::Receiver<JobStatus>,
) -> Result<RolloutJobSummary, EncryptionConfChangeError> {
    loop {
        match status_rx.borrow().clone() {
            JobStatus::Running => {}
            JobStatus::Finished(res) => return res,
        }

        if status_rx.changed().await.is_err() {
            match status_rx.borrow().clone() {
                JobStatus::Finished(res) => return res,
                JobStatus::Running => {
                    return Err(EncryptionConfChangeError::failed(
                        "job status channel dropped while still running",
                    ));
                }
            }
        }
    }
}

fn parse_keyspace_config_u64(
    config: &HashMap<String, String>,
    key: &str,
) -> Result<Option<u64>, EncryptionConfChangeError> {
    let Some(v) = config.get(key) else {
        return Ok(None);
    };
    let parsed = v.parse::<u64>().map_err(|e| {
        EncryptionConfChangeError::failed(format!(
            "invalid {} in PD keyspace config: value={:?}, err={}",
            key, v, e
        ))
    })?;
    Ok(Some(parsed))
}

fn parse_keyspace_config_duration(
    config: &HashMap<String, String>,
    key: &str,
) -> Result<Option<Duration>, EncryptionConfChangeError> {
    let Some(v) = config.get(key) else {
        return Ok(None);
    };
    let v = v.trim();
    if v.is_empty() {
        return Ok(None);
    }

    let (num_str, unit) = match v.chars().last() {
        Some(last) if last.is_ascii_digit() => (v, 's'),
        Some(last) => (&v[..v.len() - last.len_utf8()], last.to_ascii_lowercase()),
        None => return Ok(None),
    };

    if num_str.is_empty() || !num_str.chars().all(|c| c.is_ascii_digit()) {
        return Err(EncryptionConfChangeError::failed(format!(
            "invalid {} in PD keyspace config: value={:?}, err=expected <int>[s|h|d] (or integer seconds)",
            key, v
        )));
    }
    let n = num_str.parse::<u64>().map_err(|e| {
        EncryptionConfChangeError::failed(format!(
            "invalid {} in PD keyspace config: value={:?}, err={}",
            key, v, e
        ))
    })?;

    let secs = match unit {
        's' => n,
        'h' => n.checked_mul(60 * 60).ok_or_else(|| {
            EncryptionConfChangeError::failed(format!(
                "invalid {} in PD keyspace config: value={:?}, err=duration overflow",
                key, v
            ))
        })?,
        'd' => n.checked_mul(24 * 60 * 60).ok_or_else(|| {
            EncryptionConfChangeError::failed(format!(
                "invalid {} in PD keyspace config: value={:?}, err=duration overflow",
                key, v
            ))
        })?,
        _ => {
            return Err(EncryptionConfChangeError::failed(format!(
                "invalid {} in PD keyspace config: value={:?}, err=unsupported unit (expected s|h|d)",
                key, v
            )));
        }
    };
    Ok(Some(Duration::from_secs(secs)))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    #[test]
    fn test_parse_keyspace_config_duration_units() {
        let mut config = HashMap::<String, String>::new();

        config.insert("k".to_owned(), "3600".to_owned());
        assert_eq!(
            parse_keyspace_config_duration(&config, "k").unwrap(),
            Some(Duration::from_secs(3600))
        );

        config.insert("k".to_owned(), "1h".to_owned());
        assert_eq!(
            parse_keyspace_config_duration(&config, "k").unwrap(),
            Some(Duration::from_secs(3600))
        );

        config.insert("k".to_owned(), "14d".to_owned());
        assert_eq!(
            parse_keyspace_config_duration(&config, "k").unwrap(),
            Some(Duration::from_secs(14 * 24 * 60 * 60))
        );

        config.insert("k".to_owned(), "0".to_owned());
        assert_eq!(
            parse_keyspace_config_duration(&config, "k").unwrap(),
            Some(Duration::from_secs(0))
        );

        config.insert("k".to_owned(), "0d".to_owned());
        assert_eq!(
            parse_keyspace_config_duration(&config, "k").unwrap(),
            Some(Duration::from_secs(0))
        );

        config.insert("k".to_owned(), "x".to_owned());
        assert!(parse_keyspace_config_duration(&config, "k").is_err());

        config.insert("k".to_owned(), "1w".to_owned());
        assert!(parse_keyspace_config_duration(&config, "k").is_err());
    }

    #[test]
    fn test_is_tiflash_store() {
        let mut store = Store::default();
        let mut label = kvproto::metapb::StoreLabel::default();
        label.key = "engine".to_owned();
        label.value = "tiflash".to_owned();
        store.mut_labels().push(label);
        assert!(is_tiflash_store(&store));

        let mut store = Store::default();
        let mut label = kvproto::metapb::StoreLabel::default();
        label.key = "engine".to_owned();
        label.value = "tiflash_compute".to_owned();
        store.mut_labels().push(label);
        assert!(is_tiflash_store(&store));

        let mut store = Store::default();
        let mut label = kvproto::metapb::StoreLabel::default();
        label.key = "engine".to_owned();
        label.value = "tikv".to_owned();
        store.mut_labels().push(label);
        assert!(!is_tiflash_store(&store));
    }

    #[test]
    fn test_load_keyspace_meta_rejects_non_enabled_state() {
        #[derive(Clone)]
        struct StubPdClient {
            meta: kvproto::keyspacepb::KeyspaceMeta,
        }

        impl security::GetSecurityManager for StubPdClient {}

        impl pd_client::PdClient for StubPdClient {
            fn get_all_keyspaces(
                &self,
                _start_id: Option<u32>,
                _limit: Option<u32>,
            ) -> pd_client::Result<Vec<kvproto::keyspacepb::KeyspaceMeta>> {
                Ok(vec![self.meta.clone()])
            }
        }

        let mut meta = kvproto::keyspacepb::KeyspaceMeta::default();
        meta.set_id(42);
        meta.set_name("ks".to_owned());
        meta.set_state(kvproto::keyspacepb::KeyspaceState::Archived);

        let mgr = EncryptionConfChangeManager::new(
            Arc::new(StubPdClient { meta }),
            OwnerCheckMode::Disabled,
        );

        let err = mgr
            .load_keyspace_encryption_status_from_pd(42)
            .unwrap_err();
        assert!(matches!(
            err,
            EncryptionConfChangeError::KeyspaceNotEnabled {
                keyspace_id: 42,
                state: kvproto::keyspacepb::KeyspaceState::Archived
            }
        ));
    }
}
