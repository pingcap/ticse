// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex},
    time::Duration,
};

use grpcio::Environment;
use pd_client::PdClient;
use spfresh::index_manager::IndexKey;
use tikv_client::{Timestamp, TimestampExt, TransactionClient, TransactionOptions};
use tokio::{runtime::Runtime, task::JoinHandle};
use txn_types::TimeStamp;

use crate::{
    metrics::{
        SPFRESH_INCREMENTAL_ACTIVE_REGIONS, SPFRESH_INCREMENTAL_APPLIED_BASE_TS,
        SPFRESH_INCREMENTAL_BUFFERED_BYTES, SPFRESH_INCREMENTAL_BUFFERED_EVENTS,
        SPFRESH_INCREMENTAL_GLOBAL_RESOLVED_TS, SPFRESH_INCREMENTAL_LAG_SECONDS,
        SPFRESH_INCREMENTAL_LIFECYCLE_STATE,
    },
    spfresh_cdc_subscriptions::{
        RegionFollowUp, SpfreshCdcSubscriptionTask, SubscriptionRuntimeError,
    },
    spfresh_incremental::{
        IncrementalUpdaterConfig, IndexIncrementalUpdater, LeaseRenewal, UpdaterError,
        persist_index_needs_rebuild, try_acquire_owner_lease, verify_and_renew_owner_lease_once,
    },
    spfresh_index_config::{
        PersistedIndexConfig, build_spfresh_index_options, parse_distance_metric,
        parse_persisted_config,
    },
};

/// Lightweight lifecycle registration tracked before the real incremental CDC
/// pipeline is attached in later Step 8 patches.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct LifecycleRegistration {
    pub key: IndexKey,
    pub base_snapshot_ts: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LifecycleRuntimeState {
    Registered,
    Running,
    Replacing,
    Stopped,
    Failed,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LifecycleStatusSnapshot {
    pub runtime_state: LifecycleRuntimeState,
    pub base_snapshot_ts: u64,
    pub is_owner: bool,
    pub applied_base_ts: u64,
    pub global_resolved_ts: u64,
    pub lag_seconds: u64,
    pub active_regions: usize,
    /// Outstanding work units seen by the lifecycle barrier: CDC buffer plus
    /// background SPFresh fixups that still need to converge before fresh
    /// benchmark reads should proceed.
    pub buffered_events: usize,
    pub buffered_bytes: usize,
    pub pending_fixups: usize,
    pub lease_expire_ts: u64,
    pub last_error: Option<String>,
}

impl LifecycleStatusSnapshot {
    fn new(base_snapshot_ts: u64) -> Self {
        Self {
            runtime_state: LifecycleRuntimeState::Registered,
            base_snapshot_ts,
            is_owner: false,
            applied_base_ts: 0,
            global_resolved_ts: 0,
            lag_seconds: 0,
            active_regions: 0,
            buffered_events: 0,
            buffered_bytes: 0,
            pending_fixups: 0,
            lease_expire_ts: 0,
            last_error: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LifecycleRegistrationSnapshot {
    pub registration: LifecycleRegistration,
    pub status: LifecycleStatusSnapshot,
    pub generation: u64,
    pub runtime_running: bool,
}

impl PartialEq<LifecycleRegistration> for LifecycleRegistrationSnapshot {
    fn eq(&self, other: &LifecycleRegistration) -> bool {
        self.registration == *other
    }
}

trait LifecycleRuntimeFactory: Send + Sync {
    fn start_runtime(
        &self,
        registration: LifecycleRegistration,
        generation: u64,
    ) -> Result<Box<dyn LifecycleRuntimeHandle>, String>;
}

trait LifecycleRuntimeHandle: Send + Sync {
    fn stop(&self) -> Result<(), String>;
}

#[derive(Default)]
struct NoopLifecycleRuntimeFactory;

impl LifecycleRuntimeFactory for NoopLifecycleRuntimeFactory {
    fn start_runtime(
        &self,
        _registration: LifecycleRegistration,
        _generation: u64,
    ) -> Result<Box<dyn LifecycleRuntimeHandle>, String> {
        Ok(Box::new(NoopLifecycleRuntimeHandle))
    }
}

struct NoopLifecycleRuntimeHandle;

impl LifecycleRuntimeHandle for NoopLifecycleRuntimeHandle {
    fn stop(&self) -> Result<(), String> {
        Ok(())
    }
}

const BOOTSTRAP_OWNER_LEASE_DURATION_MS: u64 = 60_000;
const OWNER_HEARTBEAT_INTERVAL_MS: u64 = BOOTSTRAP_OWNER_LEASE_DURATION_MS / 3;
const OWNER_IDLE_DELAY: Duration = Duration::from_millis(100);
const OWNER_SERVICE_SAFE_POINT_TTL_SECS: u64 = 60;
const OWNER_SERVICE_SAFE_POINT_REFRESH_INTERVAL_MS: u64 = 20_000;
const OWNER_APPLIED_BASE_TS_LAG_BUDGET_MS: u64 = 5 * 60 * 1000;
const OWNER_EMPTY_REGION_RESCAN_INTERVAL_MS: u64 = 1_000;
const BOOTSTRAP_TICDC_VERSION: &str = "cloud-worker-spfresh-bootstrap";
// Keep the updater bounded, but leave enough room for async load bursts so the
// final optimize barrier absorbs the tail instead of turning load into a
// quasi-synchronous 4K-row pump.
const BOOTSTRAP_INCREMENTAL_CONFIG: IncrementalUpdaterConfig = IncrementalUpdaterConfig {
    max_buffered_events: 16_384,
    max_buffered_bytes: 128 * 1024 * 1024,
    max_events_per_commit: 4_096,
    max_bytes_per_commit: 16 * 1024 * 1024,
};

struct ProductionLifecycleRuntimeFactory {
    registrations: Arc<Mutex<HashMap<IndexKey, ManagedLifecycleEntry>>>,
    pd: Arc<dyn PdClient>,
    runtime: Arc<Runtime>,
    txn_client: TransactionClient,
    index_manager: spfresh::index_manager::IndexManager,
    grpc_env: Arc<Environment>,
}

struct ProductionLifecycleRuntimeHandle {
    bootstrap_task: Mutex<Option<JoinHandle<()>>>,
    owner_task: Mutex<Option<JoinHandle<()>>>,
}

struct OwnerRuntimePayload {
    task: SpfreshCdcSubscriptionTask,
    lease_expire_ts: u64,
}

struct OwnerSnapshotUpdate {
    now_ts: u64,
    lease_expire_ts: u64,
    runtime_state: LifecycleRuntimeState,
    runtime_running: bool,
    is_owner: bool,
    last_error: Option<String>,
}

struct BootstrapResult {
    status: LifecycleStatusSnapshot,
    owner_runtime: Option<OwnerRuntimePayload>,
    runtime_running: bool,
}

impl ProductionLifecycleRuntimeFactory {
    fn new(
        registrations: Arc<Mutex<HashMap<IndexKey, ManagedLifecycleEntry>>>,
        pd: Arc<dyn PdClient>,
        runtime: Arc<Runtime>,
        txn_client: TransactionClient,
        index_manager: spfresh::index_manager::IndexManager,
    ) -> Self {
        Self {
            registrations,
            pd,
            runtime,
            txn_client,
            index_manager,
            grpc_env: Arc::new(Environment::new(1)),
        }
    }

    fn update_entry(
        registrations: &Arc<Mutex<HashMap<IndexKey, ManagedLifecycleEntry>>>,
        key: IndexKey,
        generation: u64,
        update: impl FnOnce(&mut ManagedLifecycleEntry),
    ) {
        let mut registrations = registrations.lock().unwrap();
        let Some(entry) = registrations.get_mut(&key) else {
            return;
        };
        if entry.generation != generation {
            return;
        }
        update(entry);
        entry.update_metrics();
    }

    fn refresh_status_from_task<U: crate::spfresh_cdc_subscriptions::IncrementalApply>(
        status: &mut LifecycleStatusSnapshot,
        task: &SpfreshCdcSubscriptionTask<U>,
        now_ts: u64,
        lease_expire_ts: u64,
    ) {
        status.is_owner = true;
        status.applied_base_ts = task.applied_base_ts();
        status.global_resolved_ts = task.global_resolved_ts();
        status.lag_seconds = lag_seconds_from_ts(now_ts, status.applied_base_ts);
        status.active_regions = task.regions().len();
        status.pending_fixups = task.pending_fixups();
        status.buffered_events = task.buffered_events().saturating_add(status.pending_fixups);
        status.buffered_bytes = task.buffered_bytes();
        status.lease_expire_ts = lease_expire_ts;
    }

    fn update_owner_snapshot<U: crate::spfresh_cdc_subscriptions::IncrementalApply>(
        registrations: &Arc<Mutex<HashMap<IndexKey, ManagedLifecycleEntry>>>,
        key: IndexKey,
        generation: u64,
        task: &SpfreshCdcSubscriptionTask<U>,
        update: OwnerSnapshotUpdate,
    ) {
        Self::update_entry(registrations, key, generation, |entry| {
            entry.status.runtime_state = update.runtime_state;
            entry.status.is_owner = update.is_owner;
            entry.status.applied_base_ts = task.applied_base_ts();
            entry.status.global_resolved_ts = task.global_resolved_ts();
            entry.status.lag_seconds =
                lag_seconds_from_ts(update.now_ts, entry.status.applied_base_ts);
            entry.status.active_regions = task.regions().len();
            entry.status.pending_fixups = task.pending_fixups();
            entry.status.buffered_events = task
                .buffered_events()
                .saturating_add(entry.status.pending_fixups);
            entry.status.buffered_bytes = task.buffered_bytes();
            entry.status.lease_expire_ts = update.lease_expire_ts;
            entry.status.last_error = update.last_error;
            entry.runtime_running = update.runtime_running;
        });
    }

    async fn prepare_lease_step(
        pd: &Arc<dyn PdClient>,
        task: &SpfreshCdcSubscriptionTask,
        current_lease_expire_ts: u64,
        next_heartbeat_ts: u64,
    ) -> Result<(LeaseRenewal, u64, u64, bool), String> {
        let now_ts = pd
            .get_tso()
            .await
            .map_err(|e| format!("get owner heartbeat tso: {e:?}"))?
            .into_inner();
        let heartbeat_due = now_ts >= next_heartbeat_ts;
        let renewed_lease_expire_ts = if heartbeat_due {
            lease_expire_ts(now_ts, BOOTSTRAP_OWNER_LEASE_DURATION_MS)
        } else {
            current_lease_expire_ts
        };
        let lease = LeaseRenewal {
            now_ts,
            renewed_lease_expire_ts,
        };
        if heartbeat_due {
            verify_and_renew_owner_lease_once(task.kv_store().as_ref(), task.owner_id(), lease)
                .await
                .map_err(Self::format_owner_step_error)?;
            Ok((
                lease,
                renewed_lease_expire_ts,
                lease_expire_ts(now_ts, OWNER_HEARTBEAT_INTERVAL_MS),
                true,
            ))
        } else {
            Ok((lease, current_lease_expire_ts, next_heartbeat_ts, false))
        }
    }

    fn format_owner_step_error(err: impl ToString) -> String {
        err.to_string()
    }

    fn format_owner_runtime_error(err: SubscriptionRuntimeError) -> String {
        match err {
            SubscriptionRuntimeError::Updater(UpdaterError::OwnerLeaseLost) => {
                "owner lease lost".to_string()
            }
            SubscriptionRuntimeError::Updater(UpdaterError::NeedsRebuild(reason)) => {
                format!("incremental runtime requires rebuild: {reason}")
            }
            other => format!("owner loop failed: {other}"),
        }
    }

    async fn process_follow_ups(
        task: &mut SpfreshCdcSubscriptionTask,
        follow_ups: Vec<RegionFollowUp>,
    ) -> Result<bool, SubscriptionRuntimeError> {
        let mut queue: VecDeque<_> = follow_ups.into();
        let mut processed = false;
        while let Some(follow_up) = queue.pop_front() {
            processed = true;
            match follow_up {
                RegionFollowUp::RetryRegion { region_id, backoff } => {
                    tokio::time::sleep(backoff).await;
                    if let Some(next) = task.retry_region(region_id).await? {
                        queue.push_back(next);
                    }
                }
                RegionFollowUp::RescanObservedRange => {
                    task.refresh_observed_range().await?;
                }
            }
        }
        Ok(processed)
    }

    fn service_safe_point_id(registration: LifecycleRegistration) -> String {
        format!(
            "cloud-worker-spfresh-k{}-t{}-i{}",
            registration.key.keyspace_id, registration.key.table_id, registration.key.index_id
        )
    }

    async fn stop_with_needs_rebuild(
        task: &SpfreshCdcSubscriptionTask,
        error: String,
    ) -> Result<(), String> {
        persist_index_needs_rebuild(task.kv_store().as_ref())
            .await
            .map_err(|persist_err| {
                format!("{error}; persist NEEDS_REBUILD failed: {persist_err}")
            })?;
        Err(error)
    }

    fn check_cached_gc_safe_point(
        pd: &Arc<dyn PdClient>,
        task: &SpfreshCdcSubscriptionTask,
        registration: LifecycleRegistration,
    ) -> Result<(), String> {
        let applied_base_ts = task.applied_base_ts();
        let gc_safe_point = pd
            .get_keyspace_gc_safepoint_v2_cache()
            .get(&registration.key.keyspace_id)
            .map(|safe_point| *safe_point)
            .unwrap_or_default();
        if gc_safe_point > applied_base_ts {
            return Err(format!(
                "gc safepoint {} exceeded applied_base_ts {} for keyspace {}",
                gc_safe_point, applied_base_ts, registration.key.keyspace_id
            ));
        }
        Ok(())
    }

    async fn refresh_service_safe_point(
        pd: &Arc<dyn PdClient>,
        task: &SpfreshCdcSubscriptionTask,
        registration: LifecycleRegistration,
        service_id: &str,
        ttl: u64,
    ) -> Result<(), String> {
        let applied_base_ts = task.applied_base_ts();
        match pd
            .update_keyspace_service_safe_point(
                registration.key.keyspace_id,
                service_id.to_string(),
                TimeStamp::new(applied_base_ts),
                Duration::from_secs(ttl),
            )
            .await
        {
            Ok(min_safe_point) => {
                if min_safe_point > applied_base_ts {
                    return Err(format!(
                        "service safepoint floor {} exceeded applied_base_ts {} for keyspace {}",
                        min_safe_point, applied_base_ts, registration.key.keyspace_id
                    ));
                }
                Ok(())
            }
            Err(pd_client::Error::UnsafeServiceGcSafePoint {
                requested,
                current_minimal,
            }) => Err(format!(
                "service safepoint update rejected as unsafe: requested {}, current minimal {}, applied_base_ts {}, keyspace {}",
                requested, current_minimal, applied_base_ts, registration.key.keyspace_id
            )),
            Err(err) => Err(format!("refresh keyspace service safepoint: {err:?}")),
        }
    }

    async fn owner_loop(
        registrations: Arc<Mutex<HashMap<IndexKey, ManagedLifecycleEntry>>>,
        pd: Arc<dyn PdClient>,
        registration: LifecycleRegistration,
        generation: u64,
        owner_runtime: OwnerRuntimePayload,
    ) {
        let OwnerRuntimePayload {
            mut task,
            lease_expire_ts: mut current_lease_expire_ts,
        } = owner_runtime;
        let mut next_heartbeat_ts = lease_expire_ts(task.owner_id(), OWNER_HEARTBEAT_INTERVAL_MS);
        let service_safe_point_id = Self::service_safe_point_id(registration);
        let mut next_service_safe_point_refresh_ts = 0;
        let mut next_empty_region_refresh_ts = 0;
        let mut last_now_ts = task.owner_id();

        let result = async {
            task.refresh_observed_range()
                .await
                .map_err(Self::format_owner_runtime_error)?;
            Self::update_owner_snapshot(
                &registrations,
                registration.key,
                generation,
                &task,
                OwnerSnapshotUpdate {
                    now_ts: task.owner_id(),
                    lease_expire_ts: current_lease_expire_ts,
                    runtime_state: LifecycleRuntimeState::Running,
                    runtime_running: true,
                    is_owner: true,
                    last_error: None,
                },
            );

            loop {
                let (lease, renewed_lease_expire_ts, current_heartbeat_ts, heartbeat_done) =
                    Self::prepare_lease_step(
                        &pd,
                        &task,
                        current_lease_expire_ts,
                        next_heartbeat_ts,
                    )
                    .await?;
                last_now_ts = lease.now_ts;
                current_lease_expire_ts = renewed_lease_expire_ts;
                next_heartbeat_ts = current_heartbeat_ts;

                if let Err(err) = Self::check_cached_gc_safe_point(&pd, &task, registration) {
                    Self::stop_with_needs_rebuild(&task, err).await?;
                }
                if lease.now_ts >= next_service_safe_point_refresh_ts {
                    // Lag only controls how long we keep pinning GC. Rebuild
                    // is still triggered by real GC-safety loss checks.
                    if should_refresh_service_safe_point(
                        lease.now_ts,
                        task.applied_base_ts(),
                        next_service_safe_point_refresh_ts,
                    ) {
                        if let Err(err) = Self::refresh_service_safe_point(
                            &pd,
                            &task,
                            registration,
                            &service_safe_point_id,
                            OWNER_SERVICE_SAFE_POINT_TTL_SECS,
                        )
                        .await
                        {
                            Self::stop_with_needs_rebuild(&task, err).await?;
                        }
                    }
                    next_service_safe_point_refresh_ts =
                        lease_expire_ts(lease.now_ts, OWNER_SERVICE_SAFE_POINT_REFRESH_INTERVAL_MS);
                }

                if heartbeat_done {
                    Self::update_owner_snapshot(
                        &registrations,
                        registration.key,
                        generation,
                        &task,
                        OwnerSnapshotUpdate {
                            now_ts: lease.now_ts,
                            lease_expire_ts: current_lease_expire_ts,
                            runtime_state: LifecycleRuntimeState::Running,
                            runtime_running: true,
                            is_owner: true,
                            last_error: None,
                        },
                    );
                }

                let mut observed_activity = heartbeat_done;
                if should_refresh_empty_observed_range(
                    lease.now_ts,
                    task.regions().len(),
                    next_empty_region_refresh_ts,
                ) {
                    task.refresh_observed_range()
                        .await
                        .map_err(Self::format_owner_runtime_error)?;
                    observed_activity = true;
                    next_empty_region_refresh_ts =
                        lease_expire_ts(lease.now_ts, OWNER_EMPTY_REGION_RESCAN_INTERVAL_MS);
                } else if !task.regions().is_empty() {
                    next_empty_region_refresh_ts = 0;
                }

                let store_ids = task.leader_store_ids();

                for store_id in store_ids {
                    let outcome = task
                        .poll_store_once(store_id, lease)
                        .await
                        .map_err(Self::format_owner_runtime_error)?;
                    if let Some(outcome) = outcome {
                        observed_activity = true;
                        if Self::process_follow_ups(&mut task, outcome.follow_ups)
                            .await
                            .map_err(Self::format_owner_runtime_error)?
                        {
                            observed_activity = true;
                        }
                    }
                    Self::update_owner_snapshot(
                        &registrations,
                        registration.key,
                        generation,
                        &task,
                        OwnerSnapshotUpdate {
                            now_ts: lease.now_ts,
                            lease_expire_ts: current_lease_expire_ts,
                            runtime_state: LifecycleRuntimeState::Running,
                            runtime_running: true,
                            is_owner: true,
                            last_error: None,
                        },
                    );
                }

                if !observed_activity {
                    tokio::time::sleep(OWNER_IDLE_DELAY).await;
                }
            }
        }
        .await;

        match result {
            Ok(()) => {
                Self::update_owner_snapshot(
                    &registrations,
                    registration.key,
                    generation,
                    &task,
                    OwnerSnapshotUpdate {
                        now_ts: last_now_ts,
                        lease_expire_ts: current_lease_expire_ts,
                        runtime_state: LifecycleRuntimeState::Stopped,
                        runtime_running: false,
                        is_owner: false,
                        last_error: None,
                    },
                );
            }
            Err(err) => {
                Self::update_owner_snapshot(
                    &registrations,
                    registration.key,
                    generation,
                    &task,
                    OwnerSnapshotUpdate {
                        now_ts: last_now_ts,
                        lease_expire_ts: current_lease_expire_ts,
                        runtime_state: LifecycleRuntimeState::Failed,
                        runtime_running: false,
                        is_owner: false,
                        last_error: Some(err),
                    },
                );
            }
        }
    }

    async fn bootstrap_runtime(
        pd: Arc<dyn PdClient>,
        txn_client: TransactionClient,
        index_manager: spfresh::index_manager::IndexManager,
        grpc_env: Arc<Environment>,
        registration: LifecycleRegistration,
    ) -> Result<BootstrapResult, String> {
        let mut status = LifecycleStatusSnapshot::new(registration.base_snapshot_ts);
        status.runtime_state = LifecycleRuntimeState::Running;

        let (cfg_value, cfg) = load_persisted_index_config(
            &txn_client,
            registration.key,
            registration.base_snapshot_ts,
        )
        .await?;
        let active = load_active_index(&index_manager, registration.key, &cfg_value, &cfg).await?;

        let meta =
            active
                .kv_store
                .get_search_metadata_at(
                    active.kv_store.current_timestamp().await.map_err(|e| {
                        format!("get current timestamp for bootstrap metadata: {e:?}")
                    })?,
                )
                .await
                .map_err(|e| format!("get bootstrap metadata: {e}"))?;

        let applied_base_ts = meta
            .applied_base_ts
            .ok_or_else(|| "bootstrap metadata missing AppliedBaseTs".to_string())?
            .0;
        status.applied_base_ts = applied_base_ts;

        match meta.index_state {
            Some(spfresh::txn::IndexState::Ready) => {}
            Some(other) => {
                return Err(format!(
                    "bootstrap requires index state Ready, got {other:?}"
                ));
            }
            None => {
                return Err("bootstrap metadata missing IndexState".to_string());
            }
        }

        let now_ts = pd
            .get_tso()
            .await
            .map_err(|e| format!("get owner lease tso: {e:?}"))?
            .into_inner();
        let lease_expire_ts = lease_expire_ts(now_ts, BOOTSTRAP_OWNER_LEASE_DURATION_MS);
        let owner_id = now_ts;
        let is_owner =
            try_acquire_owner_lease(active.kv_store.as_ref(), owner_id, now_ts, lease_expire_ts)
                .await
                .map_err(|e| format!("acquire incremental owner lease: {e}"))?;

        status.is_owner = is_owner;
        status.lag_seconds = lag_seconds_from_ts(now_ts, status.applied_base_ts);
        if !is_owner {
            return Ok(BootstrapResult {
                status,
                owner_runtime: None,
                runtime_running: true,
            });
        }

        let updater = IndexIncrementalUpdater::new(
            active.kv_store.clone(),
            active.index.clone(),
            cfg.vector_column_id,
            owner_id,
            BOOTSTRAP_INCREMENTAL_CONFIG,
        )
        .await
        .map_err(|e| format!("create incremental updater: {e}"))?;
        let task = SpfreshCdcSubscriptionTask::new(
            pd,
            grpc_env,
            registration.key.keyspace_id,
            registration.key.table_id,
            cfg.vector_column_id,
            BOOTSTRAP_TICDC_VERSION,
            1,
            updater,
        )
        .map_err(|e| format!("create cdc subscription task: {e}"))?;
        Self::refresh_status_from_task(&mut status, &task, now_ts, lease_expire_ts);

        Ok(BootstrapResult {
            status,
            owner_runtime: Some(OwnerRuntimePayload {
                task,
                lease_expire_ts,
            }),
            runtime_running: true,
        })
    }
}

impl LifecycleRuntimeFactory for ProductionLifecycleRuntimeFactory {
    fn start_runtime(
        &self,
        registration: LifecycleRegistration,
        generation: u64,
    ) -> Result<Box<dyn LifecycleRuntimeHandle>, String> {
        let handle = Arc::new(ProductionLifecycleRuntimeHandle {
            bootstrap_task: Mutex::new(None),
            owner_task: Mutex::new(None),
        });
        let handle_for_task = handle.clone();
        let registrations = self.registrations.clone();
        let pd = self.pd.clone();
        let runtime = self.runtime.clone();
        let txn_client = self.txn_client.clone();
        let index_manager = self.index_manager.clone();
        let grpc_env = self.grpc_env.clone();

        let task = self.runtime.spawn(async move {
            let pd_for_owner = pd.clone();
            let result =
                Self::bootstrap_runtime(pd, txn_client, index_manager, grpc_env, registration)
                    .await;
            Self::update_entry(&registrations, registration.key, generation, |entry| {
                match result {
                    Ok(bootstrap) => {
                        entry.status = bootstrap.status;
                        entry.runtime_running = bootstrap.runtime_running;
                        if let Some(owner_runtime) = bootstrap.owner_runtime {
                            let owner_task = runtime.spawn(Self::owner_loop(
                                registrations.clone(),
                                pd_for_owner.clone(),
                                registration,
                                generation,
                                owner_runtime,
                            ));
                            *handle_for_task.owner_task.lock().unwrap() = Some(owner_task);
                        }
                    }
                    Err(err) => {
                        entry.status.runtime_state = LifecycleRuntimeState::Failed;
                        entry.status.last_error = Some(err);
                        entry.runtime_running = false;
                    }
                }
                entry.update_metrics();
            });
            *handle_for_task.bootstrap_task.lock().unwrap() = None;
        });
        *handle.bootstrap_task.lock().unwrap() = Some(task);

        Ok(Box::new(handle))
    }
}

impl LifecycleRuntimeHandle for Arc<ProductionLifecycleRuntimeHandle> {
    fn stop(&self) -> Result<(), String> {
        if let Some(task) = self.bootstrap_task.lock().unwrap().take() {
            task.abort();
        }
        if let Some(task) = self.owner_task.lock().unwrap().take() {
            task.abort();
        }
        Ok(())
    }
}

async fn load_persisted_index_config(
    txn_client: &TransactionClient,
    key: IndexKey,
    read_ts: u64,
) -> Result<(Vec<u8>, PersistedIndexConfig), String> {
    let prefix = spfresh::encode_index_key_prefix(key.keyspace_id, key.table_id, key.index_id);
    let config_key = spfresh::kvstore::KvStore::index_config_key(&prefix);
    let mut snapshot = txn_client.snapshot(
        Timestamp::from_version(read_ts),
        TransactionOptions::new_pessimistic(),
    );
    let value = snapshot
        .get(config_key.clone())
        .await
        .map_err(|e| format!("get persisted index config at read_ts={read_ts}: {e:?}"))?;
    let value = match value {
        Some(value) => value,
        None => {
            // The persisted index config is written by DDL metadata updates, so
            // it may become visible after the base snapshot ts that the
            // incremental lifecycle uses for AppliedBaseTs semantics. Fall back
            // to a fresh timestamp so bootstrap can observe the config and then
            // continue using AppliedBaseTs for lagged-but-self-consistent reads.
            let latest_ts = txn_client
                .current_timestamp()
                .await
                .map_err(|e| format!("get current timestamp for persisted index config: {e:?}"))?
                .version();
            if latest_ts <= read_ts {
                return Err("index config not found".to_string());
            }
            let mut latest_snapshot = txn_client.snapshot(
                Timestamp::from_version(latest_ts),
                TransactionOptions::new_pessimistic(),
            );
            latest_snapshot
                .get(config_key)
                .await
                .map_err(|e| {
                    format!(
                        "get persisted index config at latest_ts={latest_ts} after read_ts={read_ts}: {e:?}"
                    )
                })?
                .ok_or_else(|| "index config not found".to_string())?
        }
    };
    let cfg = parse_persisted_config(&value)?;
    Ok((value, cfg))
}

async fn load_active_index(
    index_manager: &spfresh::index_manager::IndexManager,
    key: IndexKey,
    cfg_value: &[u8],
    cfg: &PersistedIndexConfig,
) -> Result<Arc<spfresh::index_manager::ActiveIndex>, String> {
    let distance_metric = parse_distance_metric(&cfg.distance_metric)?;
    let options = build_spfresh_index_options(&cfg.index_options)?;
    index_manager
        .get_or_load(
            key,
            spfresh::index_manager::IndexInitConfig {
                dims: cfg.dims,
                distance_metric,
                seed: cfg.seed,
                vector_column_id: cfg.vector_column_id,
                options,
                index_config_value: cfg_value.to_vec(),
            },
        )
        .await
        .map_err(|e| format!("open existing index: {e}"))
}

fn lease_expire_ts(now_ts: u64, duration_ms: u64) -> u64 {
    let now = TimeStamp::new(now_ts);
    TimeStamp::compose(now.physical().saturating_add(duration_ms), now.logical()).into_inner()
}

fn applied_base_ts_lag_ms(now_ts: u64, applied_base_ts: u64) -> u64 {
    if now_ts == 0 || applied_base_ts == 0 {
        return 0;
    }
    TimeStamp::new(now_ts)
        .physical()
        .saturating_sub(TimeStamp::new(applied_base_ts).physical())
}

fn should_refresh_service_safe_point(
    now_ts: u64,
    applied_base_ts: u64,
    next_refresh_ts: u64,
) -> bool {
    now_ts >= next_refresh_ts
        && applied_base_ts_lag_ms(now_ts, applied_base_ts) <= OWNER_APPLIED_BASE_TS_LAG_BUDGET_MS
}

fn should_refresh_empty_observed_range(
    now_ts: u64,
    active_regions: usize,
    next_refresh_ts: u64,
) -> bool {
    active_regions == 0 && now_ts >= next_refresh_ts
}

fn lag_seconds_from_ts(now_ts: u64, ts: u64) -> u64 {
    if now_ts == 0 || ts == 0 {
        return 0;
    }
    TimeStamp::new(now_ts)
        .physical()
        .saturating_sub(TimeStamp::new(ts).physical())
        / 1000
}

struct ManagedLifecycleEntry {
    registration: LifecycleRegistration,
    status: LifecycleStatusSnapshot,
    generation: u64,
    runtime_running: bool,
    handle: Option<Box<dyn LifecycleRuntimeHandle>>,
}

impl ManagedLifecycleEntry {
    fn snapshot(&self) -> LifecycleRegistrationSnapshot {
        LifecycleRegistrationSnapshot {
            registration: self.registration,
            status: self.status.clone(),
            generation: self.generation,
            runtime_running: self.runtime_running,
        }
    }

    fn metric_label_values(&self) -> [String; 3] {
        [
            self.registration.key.keyspace_id.to_string(),
            self.registration.key.table_id.to_string(),
            self.registration.key.index_id.to_string(),
        ]
    }

    fn update_metrics(&self) {
        let labels = self.metric_label_values();
        let label_refs = [&labels[0][..], &labels[1][..], &labels[2][..]];
        SPFRESH_INCREMENTAL_APPLIED_BASE_TS
            .with_label_values(&label_refs)
            .set(self.status.applied_base_ts as i64);
        SPFRESH_INCREMENTAL_GLOBAL_RESOLVED_TS
            .with_label_values(&label_refs)
            .set(self.status.global_resolved_ts as i64);
        SPFRESH_INCREMENTAL_LAG_SECONDS
            .with_label_values(&label_refs)
            .set(self.status.lag_seconds as f64);
        SPFRESH_INCREMENTAL_BUFFERED_EVENTS
            .with_label_values(&label_refs)
            .set(self.status.buffered_events as i64);
        SPFRESH_INCREMENTAL_BUFFERED_BYTES
            .with_label_values(&label_refs)
            .set(self.status.buffered_bytes as i64);
        SPFRESH_INCREMENTAL_ACTIVE_REGIONS
            .with_label_values(&label_refs)
            .set(self.status.active_regions as i64);

        for state in LifecycleRuntimeState::metric_labels() {
            let state_labels = [&labels[0][..], &labels[1][..], &labels[2][..], state];
            SPFRESH_INCREMENTAL_LIFECYCLE_STATE
                .with_label_values(&state_labels)
                .set((state == self.status.runtime_state.as_metric_label()) as i64);
        }
    }
}

impl LifecycleRuntimeState {
    pub(crate) fn as_metric_label(self) -> &'static str {
        match self {
            LifecycleRuntimeState::Registered => "registered",
            LifecycleRuntimeState::Running => "running",
            LifecycleRuntimeState::Replacing => "replacing",
            LifecycleRuntimeState::Stopped => "stopped",
            LifecycleRuntimeState::Failed => "failed",
        }
    }

    fn metric_labels() -> [&'static str; 5] {
        ["registered", "running", "replacing", "stopped", "failed"]
    }
}

pub(crate) struct SpfreshIncrementalLifecycleManager {
    runtime_factory: Arc<dyn LifecycleRuntimeFactory>,
    registrations: Arc<Mutex<HashMap<IndexKey, ManagedLifecycleEntry>>>,
}

impl Default for SpfreshIncrementalLifecycleManager {
    fn default() -> Self {
        Self::with_runtime_factory(Arc::new(NoopLifecycleRuntimeFactory))
    }
}

impl SpfreshIncrementalLifecycleManager {
    #[cfg(test)]
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn new_production(
        pd: Arc<dyn PdClient>,
        runtime: Arc<Runtime>,
        txn_client: TransactionClient,
        index_manager: spfresh::index_manager::IndexManager,
    ) -> Self {
        let registrations = Arc::new(Mutex::new(HashMap::new()));
        let runtime_factory = Arc::new(ProductionLifecycleRuntimeFactory::new(
            registrations.clone(),
            pd,
            runtime,
            txn_client,
            index_manager,
        ));
        Self {
            runtime_factory,
            registrations,
        }
    }

    fn with_runtime_factory(runtime_factory: Arc<dyn LifecycleRuntimeFactory>) -> Self {
        Self {
            runtime_factory,
            registrations: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub(crate) fn register_ready_index(
        &self,
        key: IndexKey,
        base_snapshot_ts: u64,
    ) -> Result<bool, String> {
        self.upsert_registration(LifecycleRegistration {
            key,
            base_snapshot_ts,
        })
    }

    pub(crate) fn recover_ready_indexes<I>(&self, entries: I) -> Result<usize, String>
    where
        I: IntoIterator<Item = LifecycleRegistration>,
    {
        let mut changed = 0usize;
        for entry in entries {
            if self.upsert_registration(entry)? {
                changed = changed.saturating_add(1);
            }
        }
        Ok(changed)
    }

    fn upsert_registration(&self, registration: LifecycleRegistration) -> Result<bool, String> {
        if registration.base_snapshot_ts == 0 {
            return Err("base_snapshot_ts must be > 0".to_string());
        }

        let mut registrations = self.registrations.lock().unwrap();
        match registrations.get_mut(&registration.key) {
            None => self.start_new_runtime(&mut registrations, registration, 1)?,
            Some(entry) if entry.registration.base_snapshot_ts == registration.base_snapshot_ts => {
                return Ok(false);
            }
            Some(entry) if entry.registration.base_snapshot_ts > registration.base_snapshot_ts => {
                return Ok(false);
            }
            Some(entry) => {
                let next_generation = entry.generation.saturating_add(1);
                self.replace_runtime(entry, registration, next_generation)?;
            }
        }
        Ok(true)
    }

    fn start_new_runtime(
        &self,
        registrations: &mut HashMap<IndexKey, ManagedLifecycleEntry>,
        registration: LifecycleRegistration,
        generation: u64,
    ) -> Result<(), String> {
        let mut status = LifecycleStatusSnapshot::new(registration.base_snapshot_ts);
        let key = registration.key;
        match self.runtime_factory.start_runtime(registration, generation) {
            Ok(handle) => {
                status.runtime_state = LifecycleRuntimeState::Running;
                let entry = ManagedLifecycleEntry {
                    registration,
                    status,
                    generation,
                    runtime_running: true,
                    handle: Some(handle),
                };
                entry.update_metrics();
                registrations.insert(key, entry);
                Ok(())
            }
            Err(err) => {
                status.runtime_state = LifecycleRuntimeState::Failed;
                status.last_error = Some(err.clone());
                let entry = ManagedLifecycleEntry {
                    registration,
                    status,
                    generation,
                    runtime_running: false,
                    handle: None,
                };
                entry.update_metrics();
                registrations.insert(key, entry);
                Err(err)
            }
        }
    }

    fn replace_runtime(
        &self,
        entry: &mut ManagedLifecycleEntry,
        registration: LifecycleRegistration,
        generation: u64,
    ) -> Result<(), String> {
        entry.status.runtime_state = LifecycleRuntimeState::Replacing;
        entry.runtime_running = false;
        entry.update_metrics();

        if let Some(handle) = entry.handle.take() {
            if let Err(err) = handle.stop() {
                entry.registration = registration;
                entry.generation = generation;
                entry.status.base_snapshot_ts = registration.base_snapshot_ts;
                entry.status.runtime_state = LifecycleRuntimeState::Failed;
                entry.status.last_error = Some(err.clone());
                entry.update_metrics();
                return Err(err);
            }
            entry.status.runtime_state = LifecycleRuntimeState::Stopped;
            entry.update_metrics();
        }

        entry.registration = registration;
        entry.generation = generation;
        entry.status = LifecycleStatusSnapshot::new(registration.base_snapshot_ts);

        match self.runtime_factory.start_runtime(registration, generation) {
            Ok(handle) => {
                entry.handle = Some(handle);
                entry.runtime_running = true;
                entry.status.runtime_state = LifecycleRuntimeState::Running;
                entry.update_metrics();
                Ok(())
            }
            Err(err) => {
                entry.handle = None;
                entry.runtime_running = false;
                entry.status.runtime_state = LifecycleRuntimeState::Failed;
                entry.status.last_error = Some(err.clone());
                entry.update_metrics();
                Err(err)
            }
        }
    }

    pub(crate) fn registrations_snapshot(&self) -> Vec<LifecycleRegistrationSnapshot> {
        let mut registrations: Vec<_> = self
            .registrations
            .lock()
            .unwrap()
            .values()
            .map(ManagedLifecycleEntry::snapshot)
            .collect();
        registrations.sort_by(|left, right| {
            (
                left.registration.key.keyspace_id,
                left.registration.key.table_id,
                left.registration.key.index_id,
            )
                .cmp(&(
                    right.registration.key.keyspace_id,
                    right.registration.key.table_id,
                    right.registration.key.index_id,
                ))
        });
        registrations
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use super::*;
    use crate::{
        metrics::{
            SPFRESH_INCREMENTAL_ACTIVE_REGIONS, SPFRESH_INCREMENTAL_APPLIED_BASE_TS,
            SPFRESH_INCREMENTAL_BUFFERED_BYTES, SPFRESH_INCREMENTAL_BUFFERED_EVENTS,
            SPFRESH_INCREMENTAL_GLOBAL_RESOLVED_TS, SPFRESH_INCREMENTAL_LAG_SECONDS,
            SPFRESH_INCREMENTAL_LIFECYCLE_STATE,
        },
        spfresh_cdc_subscriptions::SpfreshCdcSubscriptionTask,
    };

    #[derive(Debug, Clone, PartialEq, Eq)]
    struct StartRecord {
        registration: LifecycleRegistration,
        generation: u64,
    }

    #[derive(Default)]
    struct MockRuntimeFactory {
        starts: Mutex<Vec<StartRecord>>,
        stops: Arc<Mutex<Vec<StartRecord>>>,
        next_handle_id: AtomicUsize,
        fail_next_start: AtomicBool,
    }

    impl MockRuntimeFactory {
        fn starts(&self) -> Vec<StartRecord> {
            self.starts.lock().unwrap().clone()
        }

        fn stops(&self) -> Vec<StartRecord> {
            self.stops.lock().unwrap().clone()
        }

        fn fail_next_start(&self) {
            self.fail_next_start.store(true, Ordering::SeqCst);
        }
    }

    impl LifecycleRuntimeFactory for MockRuntimeFactory {
        fn start_runtime(
            &self,
            registration: LifecycleRegistration,
            generation: u64,
        ) -> Result<Box<dyn LifecycleRuntimeHandle>, String> {
            if self.fail_next_start.swap(false, Ordering::SeqCst) {
                return Err(format!(
                    "injected start failure for base_snapshot_ts={}",
                    registration.base_snapshot_ts
                ));
            }

            let record = StartRecord {
                registration,
                generation,
            };
            self.starts.lock().unwrap().push(record.clone());
            let handle = MockRuntimeHandle {
                factory: Arc::new(self.clone_for_handle()),
                record,
                stopped: AtomicBool::new(false),
                _handle_id: self.next_handle_id.fetch_add(1, Ordering::SeqCst),
            };
            Ok(Box::new(handle))
        }
    }

    impl MockRuntimeFactory {
        fn clone_for_handle(&self) -> MockRuntimeFactoryHandleState {
            MockRuntimeFactoryHandleState {
                stops_target: self.stops.clone(),
            }
        }
    }

    #[derive(Clone)]
    struct MockRuntimeFactoryHandleState {
        stops_target: Arc<Mutex<Vec<StartRecord>>>,
    }

    struct MockRuntimeHandle {
        factory: Arc<MockRuntimeFactoryHandleState>,
        record: StartRecord,
        stopped: AtomicBool,
        _handle_id: usize,
    }

    impl LifecycleRuntimeHandle for MockRuntimeHandle {
        fn stop(&self) -> Result<(), String> {
            if !self.stopped.swap(true, Ordering::SeqCst) {
                self.factory
                    .stops_target
                    .lock()
                    .unwrap()
                    .push(self.record.clone());
            }
            Ok(())
        }
    }

    fn manager_with_mock_factory() -> (SpfreshIncrementalLifecycleManager, Arc<MockRuntimeFactory>)
    {
        let factory = Arc::new(MockRuntimeFactory::default());
        let manager = SpfreshIncrementalLifecycleManager::with_runtime_factory(factory.clone());
        (manager, factory)
    }

    #[derive(Debug)]
    struct DummyPdClient;

    impl security::GetSecurityManager for DummyPdClient {}
    impl PdClient for DummyPdClient {
        fn get_cluster_id(&self) -> pd_client::Result<u64> {
            Ok(1)
        }
    }

    #[derive(Debug)]
    struct MockUpdater {
        applied_base_ts: u64,
        buffered_events: usize,
        buffered_bytes: usize,
        pending_fixups: usize,
    }

    #[async_trait::async_trait]
    impl crate::spfresh_cdc_subscriptions::IncrementalApply for MockUpdater {
        async fn push_row(
            &mut self,
            _change: crate::spfresh_incremental::RowChange,
        ) -> Result<(), crate::spfresh_incremental::UpdaterError> {
            Ok(())
        }

        fn push_resolved_ts(&mut self, _resolved_ts: u64) {}

        async fn apply_ready(
            &mut self,
            _lease: crate::spfresh_incremental::LeaseRenewal,
        ) -> Result<
            crate::spfresh_incremental::ApplyOutcome,
            crate::spfresh_incremental::UpdaterError,
        > {
            Ok(crate::spfresh_incremental::ApplyOutcome::NoProgress)
        }

        fn applied_base_ts(&self) -> u64 {
            self.applied_base_ts
        }

        fn buffered_events(&self) -> usize {
            self.buffered_events
        }

        fn buffered_bytes(&self) -> usize {
            self.buffered_bytes
        }

        fn pending_fixups(&self) -> usize {
            self.pending_fixups
        }
    }

    fn lifecycle_key(keyspace_id: u32, table_id: i64, index_id: i64) -> IndexKey {
        IndexKey {
            keyspace_id,
            table_id,
            index_id,
        }
    }

    #[test]
    fn test_service_safe_point_refresh_skips_when_lag_budget_exceeded() {
        let applied_base_ts = TimeStamp::compose(10_000, 7).into_inner();
        let now_ts =
            TimeStamp::compose(10_000 + OWNER_APPLIED_BASE_TS_LAG_BUDGET_MS + 1, 99).into_inner();

        assert_eq!(
            applied_base_ts_lag_ms(now_ts, applied_base_ts),
            OWNER_APPLIED_BASE_TS_LAG_BUDGET_MS + 1
        );
        assert!(!should_refresh_service_safe_point(
            now_ts,
            applied_base_ts,
            0
        ));
    }

    #[test]
    fn test_service_safe_point_refresh_requires_due_deadline_and_budget() {
        let applied_base_ts = TimeStamp::compose(20_000, 5).into_inner();
        let now_ts =
            TimeStamp::compose(20_000 + OWNER_APPLIED_BASE_TS_LAG_BUDGET_MS, 11).into_inner();
        let next_refresh_ts =
            TimeStamp::compose(20_000 + OWNER_APPLIED_BASE_TS_LAG_BUDGET_MS + 1, 0).into_inner();

        assert_eq!(
            applied_base_ts_lag_ms(now_ts, applied_base_ts),
            OWNER_APPLIED_BASE_TS_LAG_BUDGET_MS
        );
        assert!(should_refresh_service_safe_point(
            now_ts,
            applied_base_ts,
            0
        ));
        assert!(!should_refresh_service_safe_point(
            now_ts,
            applied_base_ts,
            next_refresh_ts
        ));
    }

    #[test]
    fn test_empty_region_rescan_requires_no_active_regions_and_due_deadline() {
        let now_ts = TimeStamp::compose(30_000, 3).into_inner();
        let next_rescan_ts = TimeStamp::compose(30_001, 0).into_inner();

        assert!(should_refresh_empty_observed_range(now_ts, 0, 0));
        assert!(!should_refresh_empty_observed_range(now_ts, 1, 0));
        assert!(!should_refresh_empty_observed_range(
            now_ts,
            0,
            next_rescan_ts
        ));
    }

    #[test]
    fn test_lifecycle_manager_dedupes_identical_registration() {
        let (manager, factory) = manager_with_mock_factory();
        let key = lifecycle_key(1, 2, 3);

        assert!(manager.register_ready_index(key, 100).unwrap());
        assert!(!manager.register_ready_index(key, 100).unwrap());

        assert_eq!(
            factory.starts(),
            vec![StartRecord {
                registration: LifecycleRegistration {
                    key,
                    base_snapshot_ts: 100,
                },
                generation: 1,
            }]
        );
        assert!(factory.stops().is_empty());
        assert_eq!(
            manager.registrations_snapshot(),
            vec![LifecycleRegistration {
                key,
                base_snapshot_ts: 100,
            }]
        );
        let snapshot = manager.registrations_snapshot().pop().unwrap();
        assert_eq!(snapshot.generation, 1);
        assert!(snapshot.runtime_running);
        assert_eq!(
            snapshot.status.runtime_state,
            LifecycleRuntimeState::Running
        );
    }

    #[test]
    fn test_lifecycle_manager_restarts_for_newer_registration() {
        let (manager, factory) = manager_with_mock_factory();
        let key = lifecycle_key(1, 2, 3);

        assert!(manager.register_ready_index(key, 100).unwrap());
        assert!(manager.register_ready_index(key, 120).unwrap());

        assert_eq!(
            factory.starts(),
            vec![
                StartRecord {
                    registration: LifecycleRegistration {
                        key,
                        base_snapshot_ts: 100,
                    },
                    generation: 1,
                },
                StartRecord {
                    registration: LifecycleRegistration {
                        key,
                        base_snapshot_ts: 120,
                    },
                    generation: 2,
                },
            ]
        );
        assert_eq!(
            factory.stops(),
            vec![StartRecord {
                registration: LifecycleRegistration {
                    key,
                    base_snapshot_ts: 100,
                },
                generation: 1,
            }]
        );

        let snapshot = manager.registrations_snapshot().pop().unwrap();
        assert_eq!(snapshot.registration.base_snapshot_ts, 120);
        assert_eq!(snapshot.generation, 2);
        assert!(snapshot.runtime_running);
        assert_eq!(
            snapshot.status.runtime_state,
            LifecycleRuntimeState::Running
        );
        assert_eq!(snapshot.status.base_snapshot_ts, 120);
    }

    #[test]
    fn test_lifecycle_manager_ignores_older_registration() {
        let (manager, factory) = manager_with_mock_factory();
        let key = lifecycle_key(1, 2, 3);

        assert!(manager.register_ready_index(key, 120).unwrap());
        assert!(!manager.register_ready_index(key, 100).unwrap());

        assert_eq!(factory.starts().len(), 1);
        assert!(factory.stops().is_empty());
        let snapshot = manager.registrations_snapshot().pop().unwrap();
        assert_eq!(snapshot.registration.base_snapshot_ts, 120);
        assert_eq!(snapshot.generation, 1);
    }

    #[test]
    fn test_recover_ready_indexes_uses_same_runtime_replacement_path() {
        let (manager, factory) = manager_with_mock_factory();
        let key = lifecycle_key(7, 8, 9);

        assert_eq!(
            manager
                .recover_ready_indexes(vec![
                    LifecycleRegistration {
                        key,
                        base_snapshot_ts: 100,
                    },
                    LifecycleRegistration {
                        key,
                        base_snapshot_ts: 100,
                    },
                    LifecycleRegistration {
                        key,
                        base_snapshot_ts: 130,
                    },
                    LifecycleRegistration {
                        key,
                        base_snapshot_ts: 110,
                    },
                ])
                .unwrap(),
            2
        );

        assert_eq!(factory.starts().len(), 2);
        assert_eq!(factory.stops().len(), 1);
        let snapshot = manager.registrations_snapshot().pop().unwrap();
        assert_eq!(snapshot.registration.base_snapshot_ts, 130);
        assert_eq!(snapshot.generation, 2);
        assert!(snapshot.runtime_running);
    }

    #[test]
    fn test_stop_restart_bookkeeping_updates_status_consistently() {
        let (manager, factory) = manager_with_mock_factory();
        let key = lifecycle_key(1, 2, 3);

        assert!(manager.register_ready_index(key, 100).unwrap());
        factory.fail_next_start();
        let err = manager.register_ready_index(key, 140).unwrap_err();

        assert!(err.contains("injected start failure"));
        assert_eq!(factory.starts().len(), 1);
        assert_eq!(factory.stops().len(), 1);

        let snapshot = manager.registrations_snapshot().pop().unwrap();
        assert_eq!(snapshot.registration.base_snapshot_ts, 140);
        assert_eq!(snapshot.generation, 2);
        assert!(!snapshot.runtime_running);
        assert_eq!(snapshot.status.runtime_state, LifecycleRuntimeState::Failed);
        assert_eq!(snapshot.status.base_snapshot_ts, 140);
        assert_eq!(
            snapshot.status.last_error,
            Some("injected start failure for base_snapshot_ts=140".to_string())
        );
    }

    #[test]
    fn test_registration_metrics_follow_snapshot_status() {
        let (manager, factory) = manager_with_mock_factory();
        let key = lifecycle_key(91, 92, 93);
        let labels = ["91", "92", "93"];

        assert!(manager.register_ready_index(key, 100).unwrap());
        assert_eq!(
            SPFRESH_INCREMENTAL_APPLIED_BASE_TS
                .with_label_values(&labels)
                .get(),
            0
        );
        assert_eq!(
            SPFRESH_INCREMENTAL_GLOBAL_RESOLVED_TS
                .with_label_values(&labels)
                .get(),
            0
        );
        assert_eq!(
            SPFRESH_INCREMENTAL_BUFFERED_EVENTS
                .with_label_values(&labels)
                .get(),
            0
        );
        assert_eq!(
            SPFRESH_INCREMENTAL_BUFFERED_BYTES
                .with_label_values(&labels)
                .get(),
            0
        );
        assert_eq!(
            SPFRESH_INCREMENTAL_ACTIVE_REGIONS
                .with_label_values(&labels)
                .get(),
            0
        );
        assert_eq!(
            SPFRESH_INCREMENTAL_LAG_SECONDS
                .with_label_values(&labels)
                .get(),
            0.0
        );
        assert_eq!(
            SPFRESH_INCREMENTAL_LIFECYCLE_STATE
                .with_label_values(&["91", "92", "93", "running"])
                .get(),
            1
        );
        assert_eq!(
            SPFRESH_INCREMENTAL_LIFECYCLE_STATE
                .with_label_values(&["91", "92", "93", "failed"])
                .get(),
            0
        );

        factory.fail_next_start();
        let _ = manager.register_ready_index(key, 140).unwrap_err();

        assert_eq!(
            SPFRESH_INCREMENTAL_LIFECYCLE_STATE
                .with_label_values(&["91", "92", "93", "running"])
                .get(),
            0
        );
        assert_eq!(
            SPFRESH_INCREMENTAL_LIFECYCLE_STATE
                .with_label_values(&["91", "92", "93", "failed"])
                .get(),
            1
        );
    }

    #[test]
    fn test_refresh_status_from_task_counts_pending_fixups_as_outstanding_work() {
        let task = SpfreshCdcSubscriptionTask::new(
            Arc::new(DummyPdClient),
            Arc::new(Environment::new(1)),
            1,
            2,
            3,
            "test",
            1,
            MockUpdater {
                applied_base_ts: 100,
                buffered_events: 5,
                buffered_bytes: 2048,
                pending_fixups: 3,
            },
        )
        .unwrap();

        let mut status = LifecycleStatusSnapshot::new(100);
        ProductionLifecycleRuntimeFactory::refresh_status_from_task(&mut status, &task, 100, 200);

        assert_eq!(status.buffered_events, 8);
        assert_eq!(status.pending_fixups, 3);
        assert_eq!(status.buffered_bytes, 2048);
    }
}
