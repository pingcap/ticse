// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashMap,
    error::Error as StdError,
    fmt,
    future::Future,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use api_version::ApiV2;
use cloud_encryption::KeyspaceEncryptionConfig;
use hyper::{Body, Request, StatusCode, Uri};
use log::{error, info};
use pd_client::{PdClient, RegionInfo};
use security::{HttpClient, SecurityManager};
use serde::{Deserialize, Serialize};
use tokio::sync::watch;
use txn_types::Key;

pub const DEFAULT_SYNC_LATEST_TIMEOUT: Duration = Duration::from_secs(30);
const DEFAULT_REMOTE_START_ROLLOUT_TIMEOUT: Duration = Duration::from_secs(30);

const KEYSPACE_CONFIG_ENCRYPTION_META_CURRENT_FILE_ID: &str = "encryption_meta_current_file_id";
const KEYSPACE_CONFIG_ENCRYPTION_META_NEXT_FILE_ID: &str = "encryption_meta_next_file_id";
const KEYSPACE_CONFIG_ENCRYPTION_META_JOB_OWNER_STORE_ID: &str =
    "encryption_meta_job_owner_store_id";
const KEYSPACE_CONFIG_ENCRYPTION: &str = "encryption";

#[derive(Clone, Debug)]
/// Controls whether this store should enforce the "rollout job owner" recorded
/// in PD keyspace config.
///
/// `Disabled` is typically used by tools/clients: they may start the job on the
/// owner store via HTTP, and don't need to prove they are the owner.
///
/// `Enforced` is used on TiKV status servers: it rejects starting/canceling
/// jobs on a non-owner store to avoid duplicate work and conflicting updates.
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

#[derive(Debug)]
pub enum EncryptionSyncError {
    Canceled,
    /// Region topology changed during rollout scan (e.g. split/merge). Caller should rescan.
    TopologyChanged(String),
    Failed(String),
}

impl EncryptionSyncError {
    fn failed(msg: impl Into<String>) -> Self {
        EncryptionSyncError::Failed(msg.into())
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
    pub encryption_meta_job_owner_store_id: Option<u64>,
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

#[derive(Clone, Debug)]
struct PdEncryptionJobState {
    meta_state: PdEncryptionMetaState,
    owner_store_id: Option<u64>,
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
        validate_ids(PdEncryptionMetaState {
            current_file_id,
            next_file_id,
        })?;

        let encryption_config = config
            .get(KEYSPACE_CONFIG_ENCRYPTION)
            .and_then(|s| serde_json::from_str::<KeyspaceEncryptionConfig>(s).ok());

        let encryption_meta_job_owner_store_id =
            parse_keyspace_config_u64(config, KEYSPACE_CONFIG_ENCRYPTION_META_JOB_OWNER_STORE_ID)?
                .filter(|id| *id != 0);

        Ok(PdKeyspaceEncryptionStatus {
            keyspace_id: meta.get_id(),
            keyspace_name: meta.get_name().to_owned(),
            encryption_config,
            meta_state: PdEncryptionMetaState {
                current_file_id,
                next_file_id,
            },
            encryption_meta_job_owner_store_id,
        })
    }

    pub async fn update_keyspace_config(
        &self,
        keyspace_id: u32,
        expected: PdEncryptionMetaState,
        target: PdEncryptionMetaState,
        extra_config: HashMap<String, Option<String>>,
    ) -> Result<PdEncryptionMetaState, EncryptionConfChangeError> {
        // Updating PD keyspace config is not an atomic transaction, so we implement a
        // best-effort compare-and-verify flow:
        // 1) verify current PD state matches `expected`
        // 2) patch config with `target` + `extra_config` (where `None` means clearing a
        //    key)
        // 3) reload and verify PD state matches `target`
        let expected = validate_ids(expected)?;
        let target = validate_ids(target)?;

        let current = self
            .load_keyspace_encryption_status_from_pd(keyspace_id)?
            .meta_state;
        if current != expected {
            return Err(EncryptionConfChangeError::failed(format!(
                "PD encryption meta file ID state changed concurrently: expected current_file_id={}, next_file_id={}, actual current_file_id={}, next_file_id={}",
                expected.current_file_id,
                expected.next_file_id,
                current.current_file_id,
                current.next_file_id
            )));
        }

        let mut config = build_ids_config(target);
        config.extend(extra_config);

        self.inner
            .pd_client
            .patch_keyspace_config(keyspace_id, config)
            .await
            .map_err(|e| {
                EncryptionConfChangeError::failed(format!("patch_keyspace_config failed: {}", e))
            })?;

        let updated = self
            .load_keyspace_encryption_status_from_pd(keyspace_id)?
            .meta_state;
        if updated != target {
            return Err(EncryptionConfChangeError::failed(format!(
                "PD encryption meta file ID state verification failed after update: expected current_file_id={}, next_file_id={}, actual current_file_id={}, next_file_id={}",
                target.current_file_id,
                target.next_file_id,
                updated.current_file_id,
                updated.next_file_id
            )));
        }

        Ok(updated)
    }

    /// Starts a local rollout job if needed.
    ///
    /// This is the TiKV-side entrypoint used by the status server endpoint
    /// (`/encryption/start_rollout_job`). The job itself runs asynchronously
    /// and performs HTTP requests to other TiKV status endpoints to sync
    /// region encryption meta, then finalizes PD state.
    pub async fn run_rollout_job(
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
            let outcome = mgr.do_rollout(keyspace_id, meta_state, cancel_rx).await;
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

    /// Cancels a local rollout job (if any) and waits for it to stop.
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

    /// Starts a rollout job on the owner store recorded in PD.
    ///
    /// This is a client-side helper: it resolves the owner store ID from PD and
    /// sends an HTTP request to that store's status server endpoint
    /// (`/encryption/start_rollout_job`). The actual job is executed on the
    /// owner store.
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
        let body_bytes =
            serde_json::to_vec(&StartRolloutJobRequest { keyspace_id }).map_err(|e| {
                EncryptionConfChangeError::failed(format!("failed to serialize request: {}", e))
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

        serde_json::from_slice(&body).map_err(|e| {
            EncryptionConfChangeError::failed(format!(
                "failed to parse start-rollout response: {}, body={}",
                e,
                String::from_utf8_lossy(&body)
            ))
        })
    }

    fn load_pd_state_for_gen_meta(
        &self,
        keyspace_id: u32,
        mode: &EncryptionMetaGenMode,
    ) -> Result<PdEncryptionMetaState, EncryptionConfChangeError> {
        let before = self
            .load_encryption_job_state_from_pd(keyspace_id)?
            .meta_state;
        if before.next_file_id != 0 {
            return Err(EncryptionConfChangeError::failed(format!(
                "keyspace {} already has a pending conf change: current_file_id={}, next_file_id={}",
                keyspace_id, before.current_file_id, before.next_file_id
            )));
        }

        if matches!(mode, EncryptionMetaGenMode::RotateDataKey { .. })
            && before.current_file_id == 0
        {
            return Err(EncryptionConfChangeError::failed(format!(
                "keyspace {} has no current encryption meta (PD current_file_id=0); use enable-cmek first",
                keyspace_id
            )));
        }

        Ok(before)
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
        // Resolve the "anchor" region (the first region of the keyspace) and
        // send the gen-meta request to its leader store. We also reuse that
        // store_id as the rollout-job owner and persist it to PD.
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
        // Remote request to another TiKV status server. The receiver generates (or
        // rotates) the encryption meta for `region_id` and returns the
        // file_id/data_key_id.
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
        // Persist the generated file ID into PD keyspace config as `next_file_id`, and
        // record `owner_store_id` so subsequent rollout requests can be routed
        // to a single owner.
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

        let mut extra_config = HashMap::new();
        extra_config.insert(
            KEYSPACE_CONFIG_ENCRYPTION_META_JOB_OWNER_STORE_ID.to_owned(),
            Some(owner_store_id.to_string()),
        );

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
            let encryption_json = serde_json::to_string(&encryption_cfg).map_err(|e| {
                EncryptionConfChangeError::failed(format!(
                    "failed to serialize encryption config: {}",
                    e
                ))
            })?;
            extra_config.insert(KEYSPACE_CONFIG_ENCRYPTION.to_owned(), Some(encryption_json));
        }

        self.update_keyspace_config(keyspace_id, pd_before, target_state, extra_config)
            .await?;

        let after = self.load_encryption_job_state_from_pd(keyspace_id)?;
        let after_owner_store_id = after.owner_store_id.unwrap_or(0);
        if after_owner_store_id != owner_store_id {
            return Err(EncryptionConfChangeError::failed(format!(
                "PD keyspace config verification failed after update: expected owner_store_id={}, actual owner_store_id={}",
                owner_store_id, after_owner_store_id
            )));
        }

        Ok(GenMetaResult {
            keyspace_id,
            pd_before,
            pd_after: after.meta_state,
            owner_store_id: Some(owner_store_id),
            gen_meta: gen_resp,
            pd_updated: true,
        })
    }

    pub async fn handle_gen_meta(
        &self,
        req: GenMetaRequest,
    ) -> Result<GenMetaResult, EncryptionConfChangeError> {
        // Orchestrates a gen-meta operation:
        // 1) precheck PD state (no pending `next_file_id`, etc)
        // 2) resolve a target TiKV store to generate meta on (anchor region leader)
        // 3) request gen-meta from that store's status endpoint
        // 4) update PD keyspace config (file IDs, owner store id, and optional
        //    encryption config)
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
        job_state: &PdEncryptionJobState,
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
    ) -> Result<PdEncryptionJobState, EncryptionConfChangeError> {
        let meta = self.load_keyspace_meta_from_pd(keyspace_id)?;
        let config = meta.get_config();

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

        Ok(PdEncryptionJobState {
            meta_state: PdEncryptionMetaState {
                current_file_id,
                next_file_id,
            },
            owner_store_id: parse_keyspace_config_u64(
                config,
                KEYSPACE_CONFIG_ENCRYPTION_META_JOB_OWNER_STORE_ID,
            )?
            .filter(|id| *id != 0),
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

        let meta = metas.pop().ok_or_else(|| {
            EncryptionConfChangeError::failed(format!("keyspace not found: {}", keyspace_id))
        })?;
        if meta.get_id() != keyspace_id {
            return Err(EncryptionConfChangeError::failed(format!(
                "keyspace not found: requested {}, got {}",
                keyspace_id,
                meta.get_id(),
            )));
        }
        Ok(meta)
    }

    /// Performs the actual rollout procedure for a keyspace.
    ///
    /// This scans all regions in the keyspace via PD, and for each region sends
    /// an HTTP request to the region leader's status endpoint
    /// (`/encryption/sync-latest`) to ensure the latest encryption meta is
    /// applied. After all regions succeed, it finalizes PD keyspace config by
    /// advancing `current_file_id` and clearing `next_file_id`.
    async fn do_rollout(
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

        let scanner = KeyspaceRegionScanner::for_keyspace(keyspace_id);
        let sync_start = Instant::now();
        let pd_client_for_sync = pd_client.clone();
        let security_mgr_for_sync = security_mgr.clone();
        let http_client_for_sync = http_client.clone();

        let (summary, regions_total, first_failure) = sync_keyspace_regions_with_rescan(
            pd_client.as_ref(),
            keyspace_id,
            scanner,
            cancel_rx.clone(),
            move |region_id, leader_store_id, expected_start_key, cancel_rx| {
                let pd_client = pd_client_for_sync.clone();
                let security_mgr = security_mgr_for_sync.clone();
                let http_client = http_client_for_sync.clone();
                async move {
                    request_region_sync_meta(
                        pd_client.as_ref(),
                        security_mgr.as_ref(),
                        &http_client,
                        keyspace_id,
                        region_id,
                        leader_store_id,
                        current_file_id,
                        next_file_id,
                        expected_start_key,
                        DEFAULT_SYNC_LATEST_TIMEOUT,
                        Some(cancel_rx),
                    )
                    .await
                    .map(|_| ())
                }
            },
        )
        .await?;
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

        let finalize_start = Instant::now();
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
        info!(
            "[CMEK] encryption conf-change job finalize finished: keyspace_id={}, elapsed_ms={}",
            keyspace_id,
            finalize_start.elapsed().as_millis() as u64
        );

        Ok(summary)
    }
}

fn validate_ids(
    state: PdEncryptionMetaState,
) -> Result<PdEncryptionMetaState, EncryptionConfChangeError> {
    if state.next_file_id != 0 && state.next_file_id <= state.current_file_id {
        return Err(EncryptionConfChangeError::failed(format!(
            "invalid encryption meta file ID state: current_file_id={}, next_file_id={}",
            state.current_file_id, state.next_file_id
        )));
    }
    Ok(state)
}

fn build_ids_config(state: PdEncryptionMetaState) -> HashMap<String, Option<String>> {
    let mut config = HashMap::new();
    config.insert(
        KEYSPACE_CONFIG_ENCRYPTION_META_CURRENT_FILE_ID.to_string(),
        Some(state.current_file_id.to_string()),
    );
    config.insert(
        KEYSPACE_CONFIG_ENCRYPTION_META_NEXT_FILE_ID.to_string(),
        if state.next_file_id == 0 {
            None
        } else {
            Some(state.next_file_id.to_string())
        },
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
    if value.is_empty() {
        return Ok(None);
    }
    let parsed = value.parse::<u64>().map_err(|e| {
        EncryptionConfChangeError::failed(format!("failed to parse {}={}: {}", key, value, e))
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

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EncryptionMetaSyncLatestRequest {
    pub keyspace_id: u32,
    pub region_id: u64,
    pub current_file_id: u64,
    pub next_file_id: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_start_key: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EncryptionMetaSyncLatestResponse {
    pub file_id: u64,
    pub data_key_id: u32,
    pub synced: bool,
}

/// Sends an HTTP request to a region leader store to sync encryption meta to
/// the latest file ID.
///
/// This calls the target store's status endpoint (`/encryption/sync-latest`).
pub async fn request_region_sync_meta(
    pd_client: &dyn PdClient,
    security_mgr: &SecurityManager,
    http_client: &HttpClient,
    keyspace_id: u32,
    region_id: u64,
    leader_store_id: u64,
    current_file_id: u64,
    next_file_id: u64,
    expected_start_key: Option<String>,
    timeout: Duration,
    cancel_rx: Option<watch::Receiver<bool>>,
) -> Result<EncryptionMetaSyncLatestResponse, EncryptionSyncError> {
    let req_body = EncryptionMetaSyncLatestRequest {
        keyspace_id,
        region_id,
        current_file_id,
        next_file_id,
        expected_start_key,
    };
    let body_bytes = serde_json::to_vec(&req_body)
        .map_err(|e| EncryptionSyncError::failed(format!("failed to serialize request: {}", e)))?;

    const MAX_ATTEMPTS: usize = 3;
    let mut store_id = leader_store_id;

    for attempt in 0..MAX_ATTEMPTS {
        if let Some(rx) = cancel_rx.as_ref() {
            if *rx.borrow() {
                return Err(EncryptionSyncError::Canceled);
            }
        }

        let store = pd_client
            .get_store_async(store_id)
            .await
            .map_err(|e| EncryptionSyncError::failed(format!("failed to get store: {}", e)))?;

        let uri = build_uri(
            security_mgr,
            store.get_status_address(),
            "/encryption/sync-latest",
        )
        .map_err(|e| EncryptionSyncError::failed(e.to_string()))?;

        let req = Request::post(uri)
            .header(hyper::header::CONTENT_TYPE, "application/json")
            .body(Body::from(body_bytes.clone()))
            .map_err(|e| EncryptionSyncError::failed(format!("failed to build request: {}", e)))?;

        let resp = tokio::time::timeout(timeout, http_client.request(req))
            .await
            .map_err(|_| EncryptionSyncError::failed("request timeout".to_owned()))?
            .map_err(|e| EncryptionSyncError::failed(format!("request failed: {}", e)))?;

        let status = resp.status();
        let body = hyper::body::to_bytes(resp.into_body())
            .await
            .map_err(|e| EncryptionSyncError::failed(format!("failed to read response: {}", e)))?;
        let body_str = String::from_utf8_lossy(&body);

        if status.is_success() {
            return serde_json::from_slice(&body).map_err(|e| {
                EncryptionSyncError::failed(format!("failed to parse response: {}", e))
            });
        }

        if status == StatusCode::CONFLICT && body_str.contains("error_code=start_key_mismatch") {
            return Err(EncryptionSyncError::TopologyChanged(body_str.to_string()));
        }

        // Retry on conflicts / not found, which are commonly caused by leader changes.
        if (status == StatusCode::CONFLICT || status == StatusCode::NOT_FOUND)
            && attempt + 1 < MAX_ATTEMPTS
        {
            let leader = pd_client
                .get_region_leader_by_id(region_id)
                .await
                .map_err(|e| {
                    EncryptionSyncError::failed(format!("failed to get region leader: {}", e))
                })?;
            let (_, leader_peer) = leader.ok_or_else(|| {
                EncryptionSyncError::failed(format!("Region {} not found in PD", region_id))
            })?;
            store_id = leader_peer.get_store_id();
            continue;
        }

        if status == StatusCode::CONFLICT {
            return Err(EncryptionSyncError::failed(format!(
                "Conflict (leader may have changed): {}",
                body_str
            )));
        }

        return Err(EncryptionSyncError::failed(format!(
            "encryption/sync-latest failed ({}): {}",
            status,
            body_str
        )));
    }

    Err(EncryptionSyncError::failed("unreachable"))
}

async fn sync_keyspace_regions_with_rescan<F, Fut>(
    pd_client: &dyn PdClient,
    keyspace_id: u32,
    mut scanner: KeyspaceRegionScanner,
    mut cancel_rx: watch::Receiver<bool>,
    mut sync_fn: F,
) -> Result<(RolloutJobSummary, u64, Option<(u64, String)>), EncryptionConfChangeError>
where
    F: FnMut(u64, u64, Option<String>, watch::Receiver<bool>) -> Fut,
    Fut: Future<Output = Result<(), EncryptionSyncError>>,
{
    let mut summary = RolloutJobSummary::default();
    let mut first_failure: Option<(u64, String)> = None;

    let mut topology_retries: usize = 0;
    let mut topology_retry_key: Option<Vec<u8>> = None;
    let mut regions_total: u64 = 0;

    const MAX_TOPOLOGY_RETRIES_PER_SCAN_KEY: usize = 20;

    loop {
        if *cancel_rx.borrow() {
            return Err(EncryptionConfChangeError::Canceled);
        }

        let scan_key = scanner.current_key.clone();
        let Some(region_info) = scanner
            .next_region(pd_client)
            .map_err(EncryptionConfChangeError::failed)?
        else {
            break;
        };

        let region_id = region_info.region.get_id();
        let leader_store_id = match region_info.leader.as_ref() {
            Some(leader) => leader.get_store_id(),
            None => {
                summary.regions_failed += 1;
                regions_total += 1;
                if first_failure.is_none() {
                    first_failure =
                        Some((region_id, "no leader in PD region info".to_owned()));
                }
                continue;
            }
        };

        let expected_start_key = match Key::from_encoded(scan_key.clone()).into_raw() {
            Ok(raw) => Some(hex::encode(raw)),
            Err(e) => {
                return Err(EncryptionConfChangeError::failed(format!(
                    "failed to decode scan key to raw: {:?}",
                    e
                )));
            }
        };

        match sync_fn(
            region_id,
            leader_store_id,
            expected_start_key,
            cancel_rx.clone(),
        )
        .await
        {
            Ok(()) => {
                topology_retries = 0;
                topology_retry_key = None;
                summary.regions_success += 1;
                regions_total += 1;
            }
            Err(EncryptionSyncError::Canceled) => {
                return Err(EncryptionConfChangeError::Canceled);
            }
            Err(EncryptionSyncError::TopologyChanged(msg)) => {
                if topology_retry_key.as_deref() == Some(&scan_key) {
                    topology_retries += 1;
                } else {
                    topology_retry_key = Some(scan_key.clone());
                    topology_retries = 1;
                }

                if topology_retries > MAX_TOPOLOGY_RETRIES_PER_SCAN_KEY {
                    return Err(EncryptionConfChangeError::failed(format!(
                        "region topology keeps changing, exceeded max retries {} for scan_key={}, last_err={}",
                        MAX_TOPOLOGY_RETRIES_PER_SCAN_KEY,
                        hex::encode(&scan_key),
                        msg,
                    )));
                }

                info!(
                    "[CMEK] sync-latest detected topology change, rescan current key: keyspace_id={}, scan_key={}, retries={}, region_id={}, err={}",
                    keyspace_id,
                    hex::encode(&scan_key),
                    topology_retries,
                    region_id,
                    msg,
                );

                // Rescan from the same key. `next_region()` has already advanced scanner's
                // progress, so rewind it.
                scanner.current_key = scan_key;
                scanner.finished = false;
                continue;
            }
            Err(EncryptionSyncError::Failed(msg)) => {
                summary.regions_failed += 1;
                regions_total += 1;
                if first_failure.is_none() {
                    first_failure = Some((region_id, msg));
                }
            }
        }
    }

    Ok((summary, regions_total, first_failure))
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

    pub fn next_region(&mut self, pd_client: &dyn PdClient) -> Result<Option<RegionInfo>, String> {
        if self.finished
            || self.current_key.is_empty()
            || self.current_key.as_slice() >= self.end_key.as_slice()
        {
            self.finished = true;
            return Ok(None);
        }

        let region_info = pd_client
            .get_region_info(&self.current_key)
            .map_err(|e| format!("Failed to get region info: {}", e))?;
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
            ));
        }

        self.current_key = region_end;
        Ok(Some(region_info))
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
            return Err(EncryptionConfChangeError::failed(
                "job status channel closed unexpectedly".to_owned(),
            ));
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };

    use kvproto::metapb;
    use security::GetSecurityManager;

    use super::*;

    struct SplitTestPdClient {
        start_key: Vec<u8>,
        mid_key: Vec<u8>,
        end_key: Vec<u8>,
        calls: AtomicUsize,
    }

    impl SplitTestPdClient {
        fn new(start_key: Vec<u8>, mid_key: Vec<u8>, end_key: Vec<u8>) -> Self {
            Self {
                start_key,
                mid_key,
                end_key,
                calls: AtomicUsize::new(0),
            }
        }
    }

    impl GetSecurityManager for SplitTestPdClient {}

    impl PdClient for SplitTestPdClient {
        fn get_region_info(&self, key: &[u8]) -> pd_client::Result<RegionInfo> {
            let call = self.calls.fetch_add(1, Ordering::SeqCst);

            let (region_id, start_key, end_key) = if call == 0 {
                // Pre-split: a single region covers the entire keyspace.
                (100, self.start_key.clone(), self.end_key.clone())
            } else if key < self.mid_key.as_slice() {
                // Post-split left region.
                (101, self.start_key.clone(), self.mid_key.clone())
            } else {
                // Post-split right region (keeps old region_id in TiKV split).
                (100, self.mid_key.clone(), self.end_key.clone())
            };

            let mut region = metapb::Region::default();
            region.set_id(region_id);
            region.set_start_key(start_key);
            region.set_end_key(end_key);

            let mut leader = metapb::Peer::default();
            leader.set_store_id(1);

            Ok(RegionInfo::new(region, Some(leader)))
        }
    }

    #[test]
    fn test_sync_keyspace_regions_rescans_on_topology_change() {
        let keyspace_id = 42u32;
        let start_raw = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
        let end_raw = ApiV2::get_keyspace_end_by_id(keyspace_id);

        let mut mid_raw = start_raw.clone();
        mid_raw.extend_from_slice(b"m");

        let start_key = Key::from_raw(&start_raw).into_encoded();
        let mid_key = Key::from_raw(&mid_raw).into_encoded();
        let end_key = Key::from_raw(&end_raw).into_encoded();

        assert!(start_key < mid_key);
        assert!(mid_key < end_key);

        let pd_client = SplitTestPdClient::new(start_key, mid_key, end_key);
        let scanner = KeyspaceRegionScanner::for_keyspace(keyspace_id);
        let (_cancel_tx, cancel_rx) = watch::channel(false);

        let start_hex = hex::encode(&start_raw);
        let mid_hex = hex::encode(&mid_raw);

        let sync_calls = Arc::new(AtomicUsize::new(0));
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();

        let (summary, regions_total, first_failure) = rt
            .block_on(sync_keyspace_regions_with_rescan(
                &pd_client,
                keyspace_id,
                scanner,
                cancel_rx,
                move |region_id, _leader_store_id, expected_start_key, _cancel_rx| {
                    let sync_calls = sync_calls.clone();
                    let start_hex = start_hex.clone();
                    let mid_hex = mid_hex.clone();
                    async move {
                        let call = sync_calls.fetch_add(1, Ordering::SeqCst);
                        match call {
                            0 => {
                                assert_eq!(region_id, 100);
                                assert_eq!(expected_start_key.as_deref(), Some(start_hex.as_str()));
                                Err(EncryptionSyncError::TopologyChanged(
                                    "error_code=start_key_mismatch".to_string(),
                                ))
                            }
                            1 => {
                                assert_eq!(region_id, 101);
                                assert_eq!(expected_start_key.as_deref(), Some(start_hex.as_str()));
                                Ok(())
                            }
                            2 => {
                                assert_eq!(region_id, 100);
                                assert_eq!(expected_start_key.as_deref(), Some(mid_hex.as_str()));
                                Ok(())
                            }
                            _ => panic!("unexpected sync call {}", call),
                        }
                    }
                },
            ))
            .unwrap();

        assert_eq!(summary.regions_success, 2);
        assert_eq!(summary.regions_failed, 0);
        assert_eq!(regions_total, 2);
        assert!(first_failure.is_none());
    }
}
