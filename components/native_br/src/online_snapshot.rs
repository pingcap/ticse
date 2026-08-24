// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashSet,
    future::Future,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use api_version::ApiV2;
use bytes::Buf;
use cloud_encryption::MasterKey;
use cloud_server::status_server::{
    ONLINE_SNAPSHOT_CAPABILITY_VERSION, OnlineSnapshotFileRefsResponse,
};
use futures::{StreamExt, TryStreamExt, stream};
use http::Request;
use hyper::Body;
use kvengine::{
    dfs::{Dfs, FileType},
    read::ONLINE_SNAPSHOT_MEM_DATA_FORMAT_VERSION,
};
use kvenginepb::ChangeSet;
use kvproto::{
    coprocessor::DelegateResponse,
    metapb::{Peer, Region, Store},
};
use pd_client::{
    PdClient,
    pd_control::{OpKind, Operator, PdControl},
    util::get_all_stores_except_tiflash_async,
};
use protobuf::Message;
use security::{HttpClient, SecurityManager};
use slog_global::{info, warn};
use tikv::storage::mvcc::Key;
use tikv_util::{box_err, box_try};
use tokio::{runtime::Runtime, sync::watch, task::JoinHandle};
use uuid::Uuid;

use crate::{
    common::{RawRegion, TableFile, send_request_to_store},
    error::{Error, Result},
    limiter::ThroughputLimiter,
    restore::RestoreConfig,
    restore_keyspace::{
        OnlineSnapshotPlacementPlan, OnlineSnapshotShard, ReportRestoreStepTrait, RestoreDeadline,
        RestoreScheduleGuard, RestoreScheduleGuardState, RestoreStep, RestoredKeyspace,
        RetainFileFilter, check_schedule_guards, restore_captured_online_snapshots, scan_regions,
    },
};

const FENCE_TTL: Duration = Duration::from_secs(5 * 60);
const FENCE_INSTALL_REQUEST_TIMEOUT: Duration = Duration::from_secs(90);
const FENCE_RENEW_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const LEASE_RENEW_INTERVAL: Duration = Duration::from_secs(20);
const SAFE_POINT_TTL: Duration = Duration::from_secs(60);
const ONLINE_SNAPSHOT_REQUEST_CONCURRENCY: usize = 32;
const SOURCE_OPERATOR_POLL_INTERVAL: Duration = Duration::from_millis(500);
const SCHEDULE_GUARD_CHECK_INTERVAL: Duration = Duration::from_secs(1);

async fn wait_while_schedule_guards_healthy<F, T>(
    scheduling_guards: &[RestoreScheduleGuardState],
    future: F,
) -> Result<T>
where
    F: Future<Output = Result<T>>,
{
    tokio::pin!(future);
    loop {
        check_schedule_guards(scheduling_guards)?;
        tokio::select! {
            result = &mut future => {
                check_schedule_guards(scheduling_guards)?;
                return result;
            }
            _ = tokio::time::sleep(SCHEDULE_GUARD_CHECK_INTERVAL) => {}
        }
    }
}

struct RestoreShardFenceLease {
    keyspace_id: u32,
    owner: String,
    initial_store_ids: HashSet<u64>,
    fenced_stores: Arc<Vec<Store>>,
    security_manager: Arc<SecurityManager>,
    client: HttpClient,
    healthy: Arc<AtomicBool>,
    stop_tx: watch::Sender<bool>,
    renew_task: JoinHandle<()>,
}

impl RestoreShardFenceLease {
    async fn acquire(
        pd_client: Arc<dyn PdClient>,
        keyspace_id: u32,
        owner: String,
    ) -> Result<Self> {
        let security_manager = pd_client.get_security_mgr();
        let client = box_try!(security_manager.http_client(hyper::Client::builder()));
        // Include tombstone Stores in the initial ID set so a Store that joins
        // and is removed during this attempt is still detected by the final
        // topology check. Only non-tombstone Stores need an installed fence.
        let initial_stores = get_all_stores_except_tiflash_async(pd_client.as_ref(), false).await?;
        let initial_store_ids = initial_stores
            .iter()
            .map(Store::get_id)
            .collect::<HashSet<_>>();
        let stores_to_install = initial_stores
            .into_iter()
            .filter(|store| store.get_state() != kvproto::metapb::StoreState::Tombstone)
            .collect::<Vec<_>>();
        let install_results = stream::iter(stores_to_install.iter().cloned())
            .map(|store| {
                let security_manager = &security_manager;
                let client = &client;
                let owner = &owner;
                async move {
                    Self::put_fence(
                        security_manager,
                        client,
                        &store,
                        keyspace_id,
                        owner,
                        Method::Install,
                    )
                    .await
                }
            })
            .buffer_unordered(ONLINE_SNAPSHOT_REQUEST_CONCURRENCY)
            .collect::<Vec<_>>()
            .await;
        if let Some(err) = install_results.into_iter().find_map(Result::err) {
            // An install request can succeed before another Store fails, or
            // the response can be lost after the Store installs its fence.
            // Remove from every Store with the same owner so retry-from-scratch
            // is not blocked by a partial attempt.
            Self::remove_from_stores(
                &security_manager,
                &client,
                &stores_to_install,
                keyspace_id,
                &owner,
            )
            .await;
            return Err(err);
        }
        let fenced_stores = Arc::new(stores_to_install);

        let healthy = Arc::new(AtomicBool::new(true));
        let (stop_tx, mut stop_rx) = watch::channel(false);
        let renew_stores = fenced_stores.clone();
        let renew_security_manager = security_manager.clone();
        let renew_client = client.clone();
        let renew_owner = owner.clone();
        let renew_healthy = healthy.clone();
        let renew_task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    changed = stop_rx.changed() => {
                        if changed.is_err() || *stop_rx.borrow() {
                            break;
                        }
                    }
                    _ = tokio::time::sleep(LEASE_RENEW_INTERVAL) => {
                        let results = stream::iter(renew_stores.iter().cloned())
                            .map(|store| {
                                let security_manager = &renew_security_manager;
                                let client = &renew_client;
                                let owner = &renew_owner;
                                async move {
                                    let store_id = store.get_id();
                                    let result = Self::put_fence(
                                        security_manager,
                                        client,
                                        &store,
                                        keyspace_id,
                                        owner,
                                        Method::Renew,
                                    )
                                    .await;
                                    (store_id, result)
                                }
                            })
                            .buffer_unordered(ONLINE_SNAPSHOT_REQUEST_CONCURRENCY)
                            .collect::<Vec<_>>()
                            .await;
                        for (store_id, result) in results {
                            if let Err(err) = result {
                                renew_healthy.store(false, Ordering::Release);
                                warn!(
                                    "failed to renew online snapshot RestoreShard fence";
                                    "store_id" => store_id,
                                    "err" => ?err,
                                );
                            }
                        }
                    }
                }
            }
        });

        Ok(Self {
            keyspace_id,
            owner,
            initial_store_ids,
            fenced_stores,
            security_manager,
            client,
            healthy,
            stop_tx,
            renew_task,
        })
    }

    fn check_healthy(&self) -> Result<()> {
        if self.healthy.load(Ordering::Acquire) {
            Ok(())
        } else {
            Err(box_err!(
                "online snapshot RestoreShard fence renewal failed"
            ))
        }
    }

    /// Proves that every Store fenced at acquisition still has this owner's
    /// unexpired fence. Store-side renewal never recreates a missing fence, so
    /// a restart or lease gap makes this validation fail.
    async fn renew_all(&self) -> Result<()> {
        let results = stream::iter(self.fenced_stores.iter().cloned())
            .map(|store| async move {
                let store_id = store.get_id();
                let result = Self::put_fence(
                    &self.security_manager,
                    &self.client,
                    &store,
                    self.keyspace_id,
                    &self.owner,
                    Method::Renew,
                )
                .await;
                (store_id, result)
            })
            .buffer_unordered(ONLINE_SNAPSHOT_REQUEST_CONCURRENCY)
            .collect::<Vec<_>>()
            .await;
        for (store_id, result) in results {
            if let Err(err) = result {
                self.healthy.store(false, Ordering::Release);
                return Err(box_err!(
                    "failed to validate online snapshot RestoreShard fence on Store {}: {:?}",
                    store_id,
                    err
                ));
            }
        }
        Ok(())
    }

    async fn check_no_new_stores(&self, pd_client: &dyn PdClient) -> Result<()> {
        let mut new_store_ids = get_all_stores_except_tiflash_async(pd_client, false)
            .await?
            .into_iter()
            .map(|store| store.get_id())
            .filter(|store_id| !self.initial_store_ids.contains(store_id))
            .collect::<Vec<_>>();
        if new_store_ids.is_empty() {
            return Ok(());
        }
        new_store_ids.sort_unstable();
        Err(box_err!(
            "TiKV Stores {:?} joined after the online snapshot RestoreShard fence was acquired; retry the attempt",
            new_store_ids
        ))
    }

    async fn close(self) {
        let _ = self.stop_tx.send(true);
        let _ = self.renew_task.await;
        Self::remove_from_stores(
            &self.security_manager,
            &self.client,
            self.fenced_stores.as_slice(),
            self.keyspace_id,
            &self.owner,
        )
        .await;
    }

    async fn remove_from_stores(
        security_manager: &SecurityManager,
        client: &HttpClient,
        stores: &[Store],
        keyspace_id: u32,
        owner: &str,
    ) {
        let results = stream::iter(stores.iter().cloned())
            .map(|store| async move {
                let store_id = store.get_id();
                let result = Self::put_fence(
                    security_manager,
                    client,
                    &store,
                    keyspace_id,
                    owner,
                    Method::Remove,
                )
                .await;
                (store_id, result)
            })
            .buffer_unordered(ONLINE_SNAPSHOT_REQUEST_CONCURRENCY)
            .collect::<Vec<_>>()
            .await;
        for (store_id, result) in results {
            if let Err(err) = result {
                warn!(
                    "failed to remove online snapshot RestoreShard fence";
                    "store_id" => store_id,
                    "err" => ?err,
                );
            }
        }
    }

    async fn put_fence(
        security_manager: &SecurityManager,
        client: &HttpClient,
        store: &Store,
        keyspace_id: u32,
        owner: &str,
        method: Method,
    ) -> Result<()> {
        let query = {
            let mut query = url::form_urlencoded::Serializer::new(String::new());
            query.append_pair("owner", owner);
            if method != Method::Remove {
                query.append_pair("ttl_secs", &FENCE_TTL.as_secs().to_string());
            }
            if method == Method::Renew {
                query.append_pair("renew", "true");
            }
            query.finish()
        };
        let uri = box_try!(security_manager.build_uri(format!(
            "{}/restore-shard/fence/{keyspace_id}?{}",
            store.get_status_address(),
            query,
        )));
        let request = match method {
            Method::Install | Method::Renew => Request::put(uri),
            Method::Remove => Request::delete(uri),
        }
        .body(Body::empty())
        .unwrap();
        let timeout = match method {
            Method::Install => FENCE_INSTALL_REQUEST_TIMEOUT,
            Method::Renew | Method::Remove => FENCE_RENEW_REQUEST_TIMEOUT,
        };
        send_request_to_store(request, store, client, timeout).await?;
        Ok(())
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Method {
    Install,
    Renew,
    Remove,
}

struct KeyspaceSafePointLease {
    pd_client: Arc<dyn PdClient>,
    keyspace_id: u32,
    service_id: String,
    healthy: Arc<AtomicBool>,
    stop_tx: watch::Sender<bool>,
    renew_task: JoinHandle<()>,
}

impl KeyspaceSafePointLease {
    async fn acquire(
        pd_client: Arc<dyn PdClient>,
        keyspace_id: u32,
        service_id: String,
        branch_ts: u64,
    ) -> Result<Self> {
        let current = pd_client
            .update_keyspace_service_safe_point(
                keyspace_id,
                service_id.clone(),
                branch_ts.into(),
                SAFE_POINT_TTL,
            )
            .await?;
        if current > branch_ts {
            return Err(box_err!(
                "source keyspace GC safe point {} has passed branch_ts {}",
                current,
                branch_ts
            ));
        }

        let healthy = Arc::new(AtomicBool::new(true));
        let renew_healthy = healthy.clone();
        let renew_pd_client = pd_client.clone();
        let renew_service_id = service_id.clone();
        let (stop_tx, mut stop_rx) = watch::channel(false);
        let renew_task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    changed = stop_rx.changed() => {
                        if changed.is_err() || *stop_rx.borrow() {
                            break;
                        }
                    }
                    _ = tokio::time::sleep(LEASE_RENEW_INTERVAL) => {
                        if let Err(err) = renew_pd_client
                            .update_keyspace_service_safe_point(
                                keyspace_id,
                                renew_service_id.clone(),
                                branch_ts.into(),
                                SAFE_POINT_TTL,
                            )
                            .await
                        {
                            renew_healthy.store(false, Ordering::Release);
                            warn!(
                                "failed to renew online snapshot GC safe point";
                                "keyspace_id" => keyspace_id,
                                "branch_ts" => branch_ts,
                                "err" => ?err,
                            );
                        }
                    }
                }
            }
        });
        Ok(Self {
            pd_client,
            keyspace_id,
            service_id,
            healthy,
            stop_tx,
            renew_task,
        })
    }

    fn check_healthy(&self) -> Result<()> {
        if self.healthy.load(Ordering::Acquire) {
            Ok(())
        } else {
            Err(box_err!("online snapshot GC safe point renewal failed"))
        }
    }

    async fn close(self) {
        let _ = self.stop_tx.send(true);
        let _ = self.renew_task.await;
        if let Err(err) = self
            .pd_client
            .remove_keyspace_service_safe_point(self.keyspace_id, self.service_id)
            .await
        {
            warn!(
                "failed to remove online snapshot GC safe point";
                "keyspace_id" => self.keyspace_id,
                "err" => ?err,
            );
        }
    }
}

async fn prepare_store(
    security_manager: &SecurityManager,
    client: &HttpClient,
    store: &Store,
    branch_ts: u64,
    timeout: Duration,
) -> Result<()> {
    let uri = box_try!(security_manager.build_uri(format!(
        "{}/kvengine/online-snapshot/prepare?branch_ts={}&wait_timeout_secs={}",
        store.get_status_address(),
        branch_ts,
        timeout.as_secs(),
    )));
    let request = Request::post(uri).body(Body::empty()).unwrap();
    send_request_to_store(request, store, client, timeout).await?;
    Ok(())
}

async fn scan_source_regions(
    pd_client: &dyn PdClient,
    keyspace_id: u32,
) -> Result<Vec<(Region, Peer)>> {
    let (start, end) = ApiV2::get_keyspace_range_by_id(keyspace_id);
    let scanned_regions = scan_regions(pd_client, &start, &end).await?;
    if scanned_regions.is_empty() {
        return Err(Error::BackupEmptyForKeyspace(keyspace_id));
    }
    let mut region_ids = HashSet::with_capacity(scanned_regions.len());
    scanned_regions
        .into_iter()
        .map(|mut scanned_region| {
            let region = scanned_region.take_region();
            let leader = scanned_region.take_leader();
            if !region_ids.insert(region.get_id()) {
                return Err(box_err!(
                    "source Region {} appeared more than once while scanning keyspace {}",
                    region.get_id(),
                    keyspace_id
                ));
            }
            if leader.get_id() == 0 {
                return Err(box_err!("source Region {} has no leader", region.get_id()));
            }
            Ok((region, leader))
        })
        .collect()
}

fn changes_source_topology(operator: &Operator) -> bool {
    let topology_kind_mask = OpKind::OpMerge as u32 | OpKind::OpRegion as u32;
    operator.kind_mask & topology_kind_mask != 0
}

fn source_topology_operator_region_ids(
    operators: &[Operator],
    regions: &[(Region, Peer)],
) -> HashSet<u64> {
    let source_region_ids = regions
        .iter()
        .map(|(region, _)| region.get_id())
        .collect::<HashSet<_>>();
    operators
        .iter()
        .filter(|operator| changes_source_topology(operator))
        .filter_map(|operator| {
            source_region_ids
                .contains(&operator.region_id)
                .then_some(operator.region_id)
        })
        .collect()
}

async fn scan_source_regions_after_operator_drain(
    pd_client: &dyn PdClient,
    pd_control: &PdControl,
    keyspace_id: u32,
    scheduling_guard: &RestoreScheduleGuardState,
    deadline: RestoreDeadline,
) -> Result<Vec<(Region, Peer)>> {
    deadline.remaining("source operator discovery")?;
    scheduling_guard.check_healthy()?;
    // Read the operator list before scanning Regions. Once schedule=deny is
    // installed, no new automatic move or merge operator should enter this
    // keyspace, so only this snapshot can overlap the following Region scan.
    let operators = pd_control.get_operators().await?;
    scheduling_guard.check_healthy()?;
    let regions = scan_source_regions(pd_client, keyspace_id).await?;
    let operator_region_ids = source_topology_operator_region_ids(&operators, &regions);
    if operator_region_ids.is_empty() {
        return Ok(regions);
    }

    info!(
        "waiting for existing source topology operators";
        "source_keyspace_id" => keyspace_id,
        "operators" => operator_region_ids.len(),
    );
    loop {
        deadline.remaining("source operator drain")?;
        scheduling_guard.check_healthy()?;
        let active_count = pd_control
            .get_operators()
            .await?
            .iter()
            .filter(|operator| operator_region_ids.contains(&operator.region_id))
            .filter(|operator| changes_source_topology(operator))
            .count();
        if active_count == 0 {
            break;
        }
        tokio::time::sleep(SOURCE_OPERATOR_POLL_INTERVAL).await;
    }

    deadline.remaining("source Region rescan after operator drain")?;
    scheduling_guard.check_healthy()?;
    let rescanned_regions = scan_source_regions(pd_client, keyspace_id).await?;
    info!(
        "rescanned source Regions after existing topology operators finished";
        "source_keyspace_id" => keyspace_id,
        "previous_regions" => regions.len(),
        "current_regions" => rescanned_regions.len(),
    );
    Ok(rescanned_regions)
}

async fn ensure_source_region_boundaries(
    pd_client: &dyn PdClient,
    keyspace_id: u32,
    timeout: Duration,
) -> Result<()> {
    let (start, end) = ApiV2::get_keyspace_range_by_id(keyspace_id);
    let encoded_start = Key::from_raw(&start).into_encoded();
    let encoded_end = Key::from_raw(&end).into_encoded();
    let mut split_keys = Vec::with_capacity(2);
    for key in [&encoded_start, &encoded_end] {
        let region = pd_client.get_region_async(key).await?;
        if region.get_start_key() != key.as_slice() {
            split_keys.push(key.clone());
        }
    }
    if !split_keys.is_empty() {
        pd_client
            .split_regions_with_retry(split_keys, timeout)
            .await?;
    }
    Ok(())
}

async fn capture_region(
    pd_client: Arc<dyn PdClient>,
    prepared_stores: Arc<tokio::sync::Mutex<HashSet<u64>>>,
    security_manager: &SecurityManager,
    client: &HttpClient,
    mut region: Region,
    mut leader: Peer,
    branch_ts: u64,
    timeout: Duration,
    max_retry: usize,
    scheduling_guards: &[RestoreScheduleGuardState],
    deadline: RestoreDeadline,
) -> Result<OnlineSnapshotShard> {
    let expected_region_id = region.get_id();
    let expected_region_ver = region.get_region_epoch().get_version();
    let mut last_error = None;

    for _ in 0..max_retry.max(1) {
        deadline.remaining("source Region capture")?;
        check_schedule_guards(scheduling_guards)?;
        if region.get_id() != expected_region_id
            || region.get_region_epoch().get_version() != expected_region_ver
        {
            return Err(Error::SourceRegionEpochChanged(expected_region_id));
        }
        let store = pd_client.get_store_async(leader.get_store_id()).await?;
        check_schedule_guards(scheduling_guards)?;
        if !prepared_stores.lock().await.contains(&store.get_id()) {
            // Leader transfer to a previously unseen Store is rare. Serialize
            // this slow path so the Store-wide backup-ts barrier runs once.
            let mut prepared = prepared_stores.lock().await;
            if !prepared.contains(&store.get_id()) {
                wait_while_schedule_guards_healthy(
                    scheduling_guards,
                    prepare_store(
                        security_manager,
                        client,
                        &store,
                        branch_ts,
                        deadline.cap_timeout(timeout, "source Store prepare")?,
                    ),
                )
                .await?;
                prepared.insert(store.get_id());
            }
        }

        let uri = box_try!(security_manager.build_uri(format!(
            "{}/kvengine/online-snapshot/capture/{}?shard_ver={}&branch_ts={}",
            store.get_status_address(),
            region.get_id(),
            region.get_region_epoch().get_version(),
            branch_ts,
        )));
        let request = Request::get(uri).body(Body::empty()).unwrap();
        let request_timeout = deadline.cap_timeout(timeout, "source Region capture")?;
        check_schedule_guards(scheduling_guards)?;
        let capture_result = wait_while_schedule_guards_healthy(
            scheduling_guards,
            send_request_to_store(request, &store, client, request_timeout),
        )
        .await;
        match capture_result {
            Ok((_, body)) => {
                let mut response = DelegateResponse::default();
                box_try!(response.merge_from_bytes(&body));
                if response.has_region_error() {
                    let region_error = response.get_region_error();
                    if region_error.has_epoch_not_match() {
                        return Err(Error::SourceRegionEpochChanged(expected_region_id));
                    }
                    last_error = Some(box_err!(
                        "source Region {} leader changed: {:?}",
                        expected_region_id,
                        region_error
                    ));
                } else if !response.get_other_error().is_empty() {
                    return Err(box_err!(
                        "source Region {} capture failed: {}",
                        expected_region_id,
                        response.get_other_error()
                    ));
                } else if response.has_locked() {
                    return Err(box_err!(
                        "online snapshot capture unexpectedly rejected a lock in Region {}",
                        expected_region_id
                    ));
                } else {
                    let mem_table_data = response.take_mem_table_data();
                    if mem_table_data.len() < std::mem::size_of::<u32>()
                        || mem_table_data.as_slice().get_u32_le()
                            != ONLINE_SNAPSHOT_MEM_DATA_FORMAT_VERSION
                    {
                        return Err(box_err!(
                            "Store {} does not support full-CF online snapshot encoding",
                            store.get_id()
                        ));
                    }
                    let mut change_set = ChangeSet::default();
                    box_try!(change_set.merge_from_bytes(&response.take_snapshot()));
                    if !change_set.has_snapshot()
                        || change_set.get_shard_id() != region.get_id()
                        || change_set.get_shard_ver() != region.get_region_epoch().get_version()
                        || response.get_mem_table_sequence()
                            != change_set.get_snapshot().get_data_sequence()
                    {
                        return Err(box_err!(
                            "online snapshot response does not match Region {}:{}",
                            region.get_id(),
                            region.get_region_epoch().get_version()
                        ));
                    }
                    let raw_region = RawRegion::from(region.clone());
                    if change_set.get_snapshot().get_outer_start() != raw_region.raw_start
                        || change_set.get_snapshot().get_outer_end() != raw_region.raw_end
                    {
                        return Err(box_err!(
                            "online snapshot range does not match source Region {}",
                            region.get_id()
                        ));
                    }
                    return Ok(OnlineSnapshotShard {
                        leader,
                        region,
                        change_set,
                        mem_table_data,
                    });
                }
            }
            Err(err) => {
                last_error = Some(err);
            }
        }

        check_schedule_guards(scheduling_guards)?;
        let Some((new_region, new_leader)) = pd_client
            .get_region_leader_by_id(expected_region_id)
            .await?
        else {
            return Err(Error::SourceRegionEpochChanged(expected_region_id));
        };
        check_schedule_guards(scheduling_guards)?;
        region = new_region;
        leader = new_leader;
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    Err(last_error.unwrap_or_else(|| {
        box_err!(
            "source Region {} capture exhausted retries",
            expected_region_id
        )
    }))
}

fn validate_source_split_refinement(
    previous: &[(Region, Peer)],
    current: &[(Region, Peer)],
) -> Result<()> {
    let (Some((previous_first, _)), Some((previous_last, _))) = (previous.first(), previous.last())
    else {
        return Err(box_err!("previous source Region scan is empty"));
    };
    let (Some((current_first, _)), Some((current_last, _))) = (current.first(), current.last())
    else {
        return Err(box_err!("source Region scan after split is empty"));
    };
    if current_first.get_start_key() != previous_first.get_start_key()
        || current_last.get_end_key() != previous_last.get_end_key()
    {
        return Err(box_err!(
            "source Region topology crossed the capture range boundary; merge detected"
        ));
    }

    let current_boundaries = current
        .iter()
        .map(|(region, _)| region.get_start_key().to_vec())
        .chain(
            current
                .last()
                .map(|(region, _)| region.get_end_key().to_vec()),
        )
        .collect::<HashSet<_>>();
    for boundary in previous
        .iter()
        .skip(1)
        .map(|(region, _)| region.get_start_key())
    {
        if !current_boundaries.contains(boundary) {
            return Err(box_err!(
                "source Region boundary {} disappeared during capture; merge detected",
                log_wrappers::hex_encode_upper(boundary)
            ));
        }
    }
    if current.len() <= previous.len() {
        return Err(box_err!(
            "source Region epoch changed without a split-only topology refinement"
        ));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn capture_source_regions_allowing_splits(
    pd_client: Arc<dyn PdClient>,
    prepared_stores: Arc<tokio::sync::Mutex<HashSet<u64>>>,
    security_manager: &SecurityManager,
    client: &HttpClient,
    source_keyspace_id: u32,
    mut regions: Vec<(Region, Peer)>,
    branch_ts: u64,
    timeout: Duration,
    max_retry: usize,
    capture_concurrency: usize,
    scheduling_guards: &[RestoreScheduleGuardState],
    deadline: RestoreDeadline,
) -> Result<Vec<OnlineSnapshotShard>> {
    loop {
        check_schedule_guards(scheduling_guards)?;
        deadline.remaining("online snapshot capture")?;
        let previous_regions = regions.clone();
        let results = stream::iter(regions)
            .map(|(region, leader)| {
                capture_region(
                    pd_client.clone(),
                    prepared_stores.clone(),
                    security_manager,
                    client,
                    region,
                    leader,
                    branch_ts,
                    timeout,
                    max_retry,
                    scheduling_guards,
                    deadline,
                )
            })
            .buffer_unordered(capture_concurrency)
            .collect::<Vec<_>>()
            .await;

        let mut captured = Vec::with_capacity(results.len());
        let mut epoch_changed = false;
        let mut first_error = None;
        for result in results {
            match result {
                Ok(snapshot) => captured.push(snapshot),
                Err(Error::SourceRegionEpochChanged(_)) => epoch_changed = true,
                Err(err) if first_error.is_none() => first_error = Some(err),
                Err(_) => {}
            }
        }
        if !epoch_changed {
            return first_error.map_or_else(|| Ok(captured), Err);
        }

        check_schedule_guards(scheduling_guards)?;
        let current_regions = wait_while_schedule_guards_healthy(
            scheduling_guards,
            scan_source_regions(pd_client.as_ref(), source_keyspace_id),
        )
        .await?;
        validate_source_split_refinement(&previous_regions, &current_regions)?;
        info!(
            "source Regions split during online snapshot capture; recapture descendants";
            "previous_regions" => previous_regions.len(),
            "current_regions" => current_regions.len(),
            "branch_ts" => branch_ts,
        );
        regions = current_regions;
    }
}

async fn prepare_current_leader_stores(
    pd_client: Arc<dyn PdClient>,
    security_manager: &SecurityManager,
    client: &HttpClient,
    regions: &[(Region, Peer)],
    branch_ts: u64,
    timeout: Duration,
    scheduling_guards: &[RestoreScheduleGuardState],
    deadline: RestoreDeadline,
) -> Result<HashSet<u64>> {
    let store_ids = regions
        .iter()
        .map(|(_, leader)| leader.get_store_id())
        .collect::<HashSet<_>>();
    let prepared = stream::iter(store_ids)
        .map(|store_id| {
            let pd_client = pd_client.clone();
            async move {
                check_schedule_guards(scheduling_guards)?;
                let store = pd_client.get_store_async(store_id).await?;
                check_schedule_guards(scheduling_guards)?;
                wait_while_schedule_guards_healthy(
                    scheduling_guards,
                    prepare_store(
                        security_manager,
                        client,
                        &store,
                        branch_ts,
                        deadline.cap_timeout(timeout, "source Store prepare")?,
                    ),
                )
                .await?;
                Ok::<_, Error>(store_id)
            }
        })
        .buffer_unordered(ONLINE_SNAPSHOT_REQUEST_CONCURRENCY)
        .try_collect::<Vec<_>>()
        .await?;
    Ok(prepared.into_iter().collect())
}

struct SourceFileRefsFilter<'a> {
    pd_client: Arc<dyn PdClient>,
    fence: &'a RestoreShardFenceLease,
    safe_point: &'a KeyspaceSafePointLease,
    security_manager: Arc<SecurityManager>,
    client: HttpClient,
    runtime: &'a Runtime,
    source_keyspace_id: u32,
    timeout: Duration,
    max_retry: usize,
    deadline: RestoreDeadline,
}

impl SourceFileRefsFilter<'_> {
    async fn fetch_region_file_refs(
        &self,
        mut region: Region,
        mut leader: Peer,
    ) -> Result<Vec<(FileType, u64)>> {
        let expected_region_id = region.get_id();
        let expected_region_ver = region.get_region_epoch().get_version();
        let mut last_error = None;

        for _ in 0..self.max_retry.max(1) {
            self.deadline.remaining("source file_refs dump")?;
            let store = self
                .pd_client
                .get_store_async(leader.get_store_id())
                .await?;
            let uri = box_try!(self.security_manager.build_uri(format!(
                "{}/kvengine/online-snapshot/file-refs/{}?shard_ver={}",
                store.get_status_address(),
                region.get_id(),
                region.get_region_epoch().get_version(),
            )));
            let request = Request::get(uri).body(Body::empty()).unwrap();
            let request_timeout = self
                .deadline
                .cap_timeout(self.timeout, "source file_refs dump")?;
            match send_request_to_store(request, &store, &self.client, request_timeout).await {
                Ok((_, body)) => {
                    match serde_json::from_slice::<OnlineSnapshotFileRefsResponse>(&body) {
                        Ok(response) => {
                            let raw_region = RawRegion::from(region.clone());
                            if response.version != ONLINE_SNAPSHOT_CAPABILITY_VERSION
                                || response.store_id != store.get_id()
                                || response.shard_id != region.get_id()
                                || response.shard_ver != region.get_region_epoch().get_version()
                                || response.outer_start != raw_region.raw_start
                                || response.outer_end != raw_region.raw_end
                            {
                                return Err(box_err!(
                                    "invalid file_refs response for source Region {}:{} from Store {}",
                                    region.get_id(),
                                    region.get_region_epoch().get_version(),
                                    store.get_id()
                                ));
                            }
                            return response
                                .files
                                .into_iter()
                                .map(|file| {
                                    FileType::from_u8(file.file_type)
                                        .map(|file_type| (file_type, file.file_id))
                                        .ok_or_else(|| {
                                            box_err!(
                                                "source Region {} returned unknown file type {}",
                                                region.get_id(),
                                                file.file_type
                                            )
                                        })
                                })
                                .collect();
                        }
                        Err(json_err) => {
                            let mut delegate = DelegateResponse::default();
                            if delegate.merge_from_bytes(&body).is_ok()
                                && delegate.has_region_error()
                                && delegate.get_region_error().has_epoch_not_match()
                            {
                                return Err(box_err!(
                                    "source Region {} epoch changed during file_refs dump",
                                    expected_region_id
                                ));
                            }
                            last_error = Some(box_err!(
                                "source Region {} returned an invalid file_refs response: {}",
                                expected_region_id,
                                json_err
                            ));
                        }
                    }
                }
                Err(err) => last_error = Some(err),
            }

            let Some((new_region, new_leader)) = self
                .pd_client
                .get_region_leader_by_id(expected_region_id)
                .await?
            else {
                return Err(box_err!(
                    "source Region {} disappeared during file_refs dump",
                    expected_region_id
                ));
            };
            if new_region.get_region_epoch().get_version() != expected_region_ver {
                return Err(box_err!(
                    "source Region {} epoch changed during file_refs dump",
                    expected_region_id
                ));
            }
            region = new_region;
            leader = new_leader;
        }

        Err(last_error.unwrap_or_else(|| {
            box_err!(
                "source Region {} file_refs dump exhausted retries",
                expected_region_id
            )
        }))
    }

    async fn collect_source_file_refs(&self) -> Result<HashSet<(FileType, u64)>> {
        self.deadline.remaining("source file_refs dump")?;
        self.fence.check_healthy()?;
        self.safe_point.check_healthy()?;
        let regions = scan_source_regions(self.pd_client.as_ref(), self.source_keyspace_id).await?;
        let responses = stream::iter(regions)
            .map(|(region, leader)| self.fetch_region_file_refs(region, leader))
            .buffer_unordered(ONLINE_SNAPSHOT_REQUEST_CONCURRENCY)
            .try_collect::<Vec<_>>()
            .await?;
        let mut files = HashSet::new();
        for response in responses {
            for file in response {
                files.insert(file);
            }
        }
        self.fence.check_healthy()?;
        self.safe_point.check_healthy()?;
        self.deadline
            .remaining("source file_refs dump completion")?;
        Ok(files)
    }
}

fn select_files_to_retain(
    target_files: Vec<TableFile>,
    source_files: &HashSet<(FileType, u64)>,
) -> Vec<TableFile> {
    let mut unique_target_files = HashSet::with_capacity(target_files.len());
    target_files
        .into_iter()
        .filter(|file| unique_target_files.insert((file.ftype, file.id)))
        .filter(|file| !source_files.contains(&(file.ftype, file.id)))
        .collect()
}

impl RetainFileFilter for SourceFileRefsFilter<'_> {
    fn filter_files(&self, target_files: Vec<TableFile>) -> Result<Vec<TableFile>> {
        self.deadline.remaining("selective file retention")?;
        let source_files = self.runtime.block_on(self.collect_source_file_refs())?;
        let target_count = target_files.len();
        let files = select_files_to_retain(target_files, &source_files);
        info!(
            "computed online snapshot selective retain set";
            "source_keyspace_id" => self.source_keyspace_id,
            "target_file_refs" => target_count,
            "source_file_refs" => source_files.len(),
            "retain_file_refs" => files.len(),
        );
        Ok(files)
    }
}

fn validate_online_snapshot_concurrency(phase: &str, concurrency: usize) -> Result<usize> {
    if concurrency == 0 {
        return Err(box_err!(
            "online snapshot {} concurrency must be greater than 0",
            phase
        ));
    }
    Ok(concurrency)
}

/// Creates a near-current branch from live source Region leader snapshots and
/// feeds it into the common keyspace restore pipeline.
#[allow(clippy::too_many_arguments)]
pub fn restore_keyspace_from_online_snapshot_with_cfg(
    config: RestoreConfig,
    keyspace_name: &str,
    target_keyspace_name: &str,
    working_path: PathBuf,
    dfs: Arc<dyn Dfs>,
    pd_client: Arc<dyn PdClient>,
    runtime: &Runtime,
    master_key: Option<MasterKey>,
    reporter: Arc<dyn ReportRestoreStepTrait>,
    limiter: Option<Arc<ThroughputLimiter>>,
) -> Result<RestoredKeyspace> {
    let capture_concurrency = validate_online_snapshot_concurrency(
        "capture",
        config.online_snapshot_capture_concurrency,
    )?;
    validate_online_snapshot_concurrency(
        "placement",
        config.online_snapshot_placement_concurrency,
    )?;
    let mut pd_control = PdControl::new(config.pd.clone(), pd_client.get_security_mgr())?;
    pd_control.set_timeout(config.timeout_pd_control.0);
    let source = runtime.block_on(pd_control.get_keyspace_by_name(keyspace_name))?;
    let target = runtime.block_on(pd_control.get_keyspace_by_name(target_keyspace_name))?;
    if source.id == target.id {
        return Err(box_err!(
            "online snapshot branch requires different source and target keyspaces"
        ));
    }
    if ApiV2::is_default_keyspace(source.id) || ApiV2::is_default_keyspace(target.id) {
        return Err(Error::RestoreWithDefaultKeyspace);
    }
    runtime.block_on(ensure_source_region_boundaries(
        pd_client.as_ref(),
        source.id,
        config.timeout_split_regions.0,
    ))?;

    let owner = format!("online-snapshot-branch-{}", Uuid::new_v4());
    let fence = runtime.block_on(RestoreShardFenceLease::acquire(
        pd_client.clone(),
        source.id,
        owner.clone(),
    ))?;
    let branch_ts = match runtime.block_on(pd_client.get_tso()) {
        Ok(branch_ts) => branch_ts.into_inner(),
        Err(err) => {
            runtime.block_on(fence.close());
            return Err(err.into());
        }
    };
    let safe_point = match runtime.block_on(KeyspaceSafePointLease::acquire(
        pd_client.clone(),
        source.id,
        owner,
        branch_ts,
    )) {
        Ok(lease) => lease,
        Err(err) => {
            runtime.block_on(fence.close());
            return Err(err);
        }
    };
    let deadline = match RestoreDeadline::after(config.online_snapshot_attempt_timeout.0) {
        Ok(deadline) => deadline,
        Err(err) => {
            runtime.block_on(safe_point.close());
            runtime.block_on(fence.close());
            return Err(err);
        }
    };

    let result = (|| {
        deadline.remaining("online snapshot source guard installation")?;
        let security_manager = pd_client.get_security_mgr();
        let client = box_try!(security_manager.http_client(hyper::Client::builder()));
        let (source_start, source_end) = ApiV2::get_keyspace_range_by_id(source.id);
        let source_ranges = vec![(source_start.as_slice(), source_end.as_slice())];
        let source_schedule_guard =
            RestoreScheduleGuard::install(pd_control.clone(), &source_ranges, true, runtime)?;
        let source_schedule_guard_state = source_schedule_guard.state();
        let regions = runtime.block_on(scan_source_regions_after_operator_drain(
            pd_client.as_ref(),
            &pd_control,
            source.id,
            &source_schedule_guard_state,
            deadline,
        ))?;
        let placement_plan = OnlineSnapshotPlacementPlan::new(&regions)?;
        placement_plan.prepare_target(
            target.id,
            pd_client.clone(),
            pd_control.clone(),
            &config,
            std::slice::from_ref(&source_schedule_guard_state),
            runtime,
            deadline,
        )?;

        let (target_start, target_end) = ApiV2::get_keyspace_range_by_id(target.id);
        let target_ranges = vec![(target_start.as_slice(), target_end.as_slice())];
        let target_schedule_guard =
            RestoreScheduleGuard::install(pd_control.clone(), &target_ranges, true, runtime)?;
        let target_schedule_guard_state = target_schedule_guard.state();
        let capture_schedule_guards = [
            source_schedule_guard_state.clone(),
            target_schedule_guard_state,
        ];
        // Close the race between placement convergence and installation of the
        // target guard. This is normally a read-only validation, but can repair
        // topology changed by an operator that started just before the guard.
        placement_plan.prepare_target(
            target.id,
            pd_client.clone(),
            pd_control.clone(),
            &config,
            &capture_schedule_guards,
            runtime,
            deadline,
        )?;

        reporter.report_step(RestoreStep::CaptureOnlineSnapshot);
        deadline.remaining("online snapshot capture")?;
        let prepared_stores = Arc::new(tokio::sync::Mutex::new(runtime.block_on(
            prepare_current_leader_stores(
                pd_client.clone(),
                &security_manager,
                &client,
                &regions,
                branch_ts,
                config.timeout_restore_snapshot.0,
                &capture_schedule_guards,
                deadline,
            ),
        )?));
        fence.check_healthy()?;
        safe_point.check_healthy()?;
        let snapshots = runtime.block_on(capture_source_regions_allowing_splits(
            pd_client.clone(),
            prepared_stores.clone(),
            &security_manager,
            &client,
            source.id,
            regions,
            branch_ts,
            config.timeout_restore_snapshot.0,
            config.max_retry,
            capture_concurrency,
            &capture_schedule_guards,
            deadline,
        ))?;
        source_schedule_guard.check_healthy()?;
        target_schedule_guard.check_healthy()?;
        drop(source_schedule_guard);
        runtime.block_on(fence.check_no_new_stores(pd_client.as_ref()))?;
        let prepared_store_ids = runtime.block_on(async { prepared_stores.lock().await.clone() });
        info!(
            "captured online source keyspace";
            "source_keyspace_id" => source.id,
            "target_keyspace_id" => target.id,
            "branch_ts" => branch_ts,
            "regions" => snapshots.len(),
            "prepared_stores" => ?prepared_store_ids,
        );
        fence.check_healthy()?;
        safe_point.check_healthy()?;

        let retain_file_filter = SourceFileRefsFilter {
            pd_client: pd_client.clone(),
            fence: &fence,
            safe_point: &safe_point,
            security_manager,
            client,
            runtime,
            source_keyspace_id: source.id,
            timeout: config.timeout_restore_snapshot.0,
            max_retry: config.max_retry,
            deadline,
        };
        let restored = restore_captured_online_snapshots(
            source.id,
            target.id,
            snapshots,
            working_path,
            dfs,
            config,
            pd_client.clone(),
            pd_control,
            runtime,
            branch_ts,
            master_key,
            reporter,
            limiter,
            Some(&retain_file_filter),
            deadline,
            target_schedule_guard,
        )?;
        fence.check_healthy()?;
        safe_point.check_healthy()?;
        runtime.block_on(fence.renew_all())?;
        runtime.block_on(fence.check_no_new_stores(pd_client.as_ref()))?;
        Ok(restored)
    })();

    runtime.block_on(safe_point.close());
    runtime.block_on(fence.close());
    result
}

#[cfg(test)]
mod tests {
    use std::{convert::Infallible, net::TcpListener};

    use hyper::{
        Response, Server,
        service::{make_service_fn, service_fn},
    };
    use parking_lot::Mutex;
    use test_pd_client::TestPdClient;
    use tokio::sync::oneshot;

    use super::*;

    #[test]
    fn test_online_snapshot_concurrency_must_be_positive() {
        assert_eq!(
            validate_online_snapshot_concurrency(
                "capture",
                crate::restore::DEFAULT_ONLINE_SNAPSHOT_CAPTURE_CONCURRENCY
            )
            .unwrap(),
            32
        );
        assert_eq!(
            validate_online_snapshot_concurrency(
                "placement",
                crate::restore::DEFAULT_ONLINE_SNAPSHOT_PLACEMENT_CONCURRENCY,
            )
            .unwrap(),
            64
        );
        validate_online_snapshot_concurrency("capture", 0).unwrap_err();
        validate_online_snapshot_concurrency("placement", 0).unwrap_err();
    }

    #[test]
    fn test_guarded_wait_stops_when_any_schedule_lease_expires() {
        let runtime = Runtime::new().unwrap();
        let source_guard = RestoreScheduleGuardState::with_valid_until_for_test(
            std::time::Instant::now() + Duration::from_secs(10),
        );
        let target_guard = RestoreScheduleGuardState::with_valid_until_for_test(
            std::time::Instant::now() + Duration::from_millis(20),
        );
        let started_at = std::time::Instant::now();

        let err = runtime
            .block_on(wait_while_schedule_guards_healthy(
                &[source_guard, target_guard],
                std::future::pending::<Result<()>>(),
            ))
            .unwrap_err();

        assert!(err.to_string().contains("lease expired"), "{err:?}");
        assert!(started_at.elapsed() < Duration::from_secs(2));
    }

    fn source_region(id: u64, start: &[u8], end: &[u8]) -> (Region, Peer) {
        let mut peer = Peer::default();
        peer.set_id(id);
        peer.set_store_id(1);
        let mut region = Region::default();
        region.set_id(id);
        region.set_start_key(start.to_vec());
        region.set_end_key(end.to_vec());
        region.mut_peers().push(peer.clone());
        (region, peer)
    }

    #[test]
    fn test_source_operator_filter_waits_only_for_overlapping_topology_changes() {
        let operator = |region_id, kind| Operator {
            region_id,
            kind_mask: kind as u32,
            ..Default::default()
        };
        let regions = vec![
            source_region(1, b"a", b"f"),
            source_region(2, b"f", b"m"),
            source_region(3, b"m", b"t"),
            source_region(4, b"t", b"z"),
        ];
        let operators = vec![
            operator(1, OpKind::OpMerge),
            operator(2, OpKind::OpRegion),
            operator(3, OpKind::OpSplit),
            operator(4, OpKind::OpLeader),
            operator(99, OpKind::OpRegion),
        ];

        assert_eq!(
            source_topology_operator_region_ids(&operators, &regions),
            HashSet::from_iter([1, 2])
        );
    }

    #[test]
    fn test_source_split_refinement_accepts_new_boundaries() {
        let previous = vec![source_region(1, b"a", b"m"), source_region(2, b"m", b"z")];
        let current = vec![
            source_region(1, b"a", b"g"),
            source_region(3, b"g", b"m"),
            source_region(2, b"m", b"z"),
        ];

        validate_source_split_refinement(&previous, &current).unwrap();
    }

    #[test]
    fn test_source_split_refinement_rejects_missing_old_boundary() {
        let previous = vec![source_region(1, b"a", b"m"), source_region(2, b"m", b"z")];
        let current = vec![source_region(1, b"a", b"z")];

        let err = validate_source_split_refinement(&previous, &current).unwrap_err();
        assert!(err.to_string().contains("merge"), "{err:?}");
    }

    #[test]
    fn test_source_split_refinement_rejects_non_split_epoch_change() {
        let previous = vec![source_region(1, b"a", b"m"), source_region(2, b"m", b"z")];
        let current = vec![source_region(3, b"a", b"m"), source_region(2, b"m", b"z")];

        let err = validate_source_split_refinement(&previous, &current).unwrap_err();
        assert!(err.to_string().contains("without a split-only"), "{err:?}");
    }

    fn start_fence_server(
        fail_install: Arc<AtomicBool>,
        installed_owner: Arc<Mutex<Option<String>>>,
    ) -> (String, oneshot::Sender<()>, JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let server = Server::from_tcp(listener)
            .unwrap()
            .serve(make_service_fn(move |_| {
                let fail_install = fail_install.clone();
                let installed_owner = installed_owner.clone();
                async move {
                    Ok::<_, Infallible>(service_fn(move |request: Request<Body>| {
                        let fail_install = fail_install.clone();
                        let installed_owner = installed_owner.clone();
                        async move {
                            let request_owner = request
                                .uri()
                                .query()
                                .and_then(|query| {
                                    url::form_urlencoded::parse(query.as_bytes())
                                        .find_map(|(key, value)| (key == "owner").then_some(value))
                                })
                                .unwrap()
                                .into_owned();
                            let renew = request.uri().query().is_some_and(|query| {
                                url::form_urlencoded::parse(query.as_bytes())
                                    .any(|(key, value)| key == "renew" && value == "true")
                            });
                            let status = if request.method() == http::Method::PUT {
                                if fail_install.load(Ordering::Acquire) {
                                    http::StatusCode::INTERNAL_SERVER_ERROR
                                } else {
                                    let mut owner = installed_owner.lock();
                                    if renew {
                                        if owner.as_ref() == Some(&request_owner) {
                                            http::StatusCode::OK
                                        } else {
                                            http::StatusCode::PRECONDITION_FAILED
                                        }
                                    } else if owner
                                        .as_ref()
                                        .is_none_or(|current| current == &request_owner)
                                    {
                                        *owner = Some(request_owner);
                                        http::StatusCode::OK
                                    } else {
                                        http::StatusCode::CONFLICT
                                    }
                                }
                            } else if request.method() == http::Method::DELETE {
                                let mut owner = installed_owner.lock();
                                if owner.as_ref() == Some(&request_owner) {
                                    *owner = None;
                                }
                                http::StatusCode::OK
                            } else {
                                http::StatusCode::METHOD_NOT_ALLOWED
                            };
                            Ok::<_, Infallible>(
                                Response::builder()
                                    .status(status)
                                    .body(Body::empty())
                                    .unwrap(),
                            )
                        }
                    }))
                }
            }))
            .with_graceful_shutdown(async {
                let _ = shutdown_rx.await;
            });
        let task = tokio::spawn(async move {
            server.await.unwrap();
        });
        (address, shutdown_tx, task)
    }

    #[tokio::test]
    async fn test_partial_fence_install_is_removed_before_retry() {
        let owner_1 = Arc::new(Mutex::new(None));
        let owner_2 = Arc::new(Mutex::new(None));
        let fail_1 = Arc::new(AtomicBool::new(false));
        let fail_2 = Arc::new(AtomicBool::new(true));
        let (address_1, shutdown_1, server_1) = start_fence_server(fail_1, owner_1.clone());
        let (address_2, shutdown_2, server_2) = start_fence_server(fail_2.clone(), owner_2.clone());

        let pd_client = Arc::new(TestPdClient::new(1, false));
        pd_client.set_bootstrap(true);
        for (store_id, address) in [(1, address_1), (2, address_2)] {
            let mut store = Store::default();
            store.set_id(store_id);
            store.set_status_address(address);
            pd_client.put_store(store).unwrap();
        }

        assert!(
            RestoreShardFenceLease::acquire(pd_client.clone(), 42, "attempt-1".to_string())
                .await
                .is_err()
        );
        assert_eq!(*owner_1.lock(), None);
        assert_eq!(*owner_2.lock(), None);

        fail_2.store(false, Ordering::Release);
        let lease = RestoreShardFenceLease::acquire(pd_client, 42, "attempt-2".to_string())
            .await
            .unwrap();
        assert_eq!(owner_1.lock().as_deref(), Some("attempt-2"));
        assert_eq!(owner_2.lock().as_deref(), Some("attempt-2"));
        lease.close().await;
        assert_eq!(*owner_1.lock(), None);
        assert_eq!(*owner_2.lock(), None);

        let _ = shutdown_1.send(());
        let _ = shutdown_2.send(());
        server_1.await.unwrap();
        server_2.await.unwrap();
    }

    #[tokio::test]
    async fn test_fence_renew_all_rejects_lost_fence() {
        let installed_owner = Arc::new(Mutex::new(None));
        let fail_install = Arc::new(AtomicBool::new(false));
        let (address, shutdown, server) = start_fence_server(fail_install, installed_owner.clone());

        let pd_client = Arc::new(TestPdClient::new(1, false));
        pd_client.set_bootstrap(true);
        let mut store = Store::default();
        store.set_id(1);
        store.set_status_address(address);
        pd_client.put_store(store).unwrap();

        let lease = RestoreShardFenceLease::acquire(pd_client, 42, "restart-check".to_string())
            .await
            .unwrap();
        lease.renew_all().await.unwrap();

        // Simulate a Store restart clearing its in-memory fence registry. A
        // renewal must validate the old fence instead of recreating it.
        *installed_owner.lock() = None;
        assert!(lease.renew_all().await.is_err());
        assert_eq!(*installed_owner.lock(), None);

        lease.close().await;
        let _ = shutdown.send(());
        server.await.unwrap();
    }

    #[tokio::test]
    async fn test_fence_rejects_store_added_during_attempt() {
        let installed_owner = Arc::new(Mutex::new(None));
        let fail_install = Arc::new(AtomicBool::new(false));
        let (address, shutdown, server) = start_fence_server(fail_install, installed_owner.clone());

        let pd_client = Arc::new(TestPdClient::new(1, false));
        pd_client.set_bootstrap(true);
        let mut active_store = Store::default();
        active_store.set_id(1);
        active_store.set_status_address(address);
        pd_client.put_store(active_store).unwrap();
        let mut old_tombstone = Store::default();
        old_tombstone.set_id(10);
        old_tombstone.set_state(kvproto::metapb::StoreState::Tombstone);
        pd_client.put_store(old_tombstone).unwrap();

        let lease =
            RestoreShardFenceLease::acquire(pd_client.clone(), 42, "store-set-check".to_string())
                .await
                .unwrap();
        lease.check_no_new_stores(pd_client.as_ref()).await.unwrap();

        // Querying all Store IDs, including tombstones, ensures that a Store
        // cannot join and leave again during the attempt without detection.
        let mut new_tombstone = Store::default();
        new_tombstone.set_id(2);
        new_tombstone.set_state(kvproto::metapb::StoreState::Tombstone);
        pd_client.put_store(new_tombstone).unwrap();
        let err = lease
            .check_no_new_stores(pd_client.as_ref())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("TiKV Stores [2] joined"));

        lease.close().await;
        assert_eq!(*installed_owner.lock(), None);
        let _ = shutdown.send(());
        server.await.unwrap();
    }

    #[tokio::test]
    async fn test_scan_source_regions_paginates_pd_requests() {
        let keyspace_id = 42;
        let region_count = crate::restore_keyspace::SCAN_REGION_BATCH_SIZE + 1;
        let (start, end) = ApiV2::get_keyspace_range_by_id(keyspace_id);
        let mut boundaries = Vec::with_capacity(region_count + 1);
        boundaries.push(Key::from_raw(&start).into_encoded());
        for index in 1..region_count {
            let mut key = start.clone();
            key.extend_from_slice(&(index as u16).to_be_bytes());
            boundaries.push(Key::from_raw(&key).into_encoded());
        }
        boundaries.push(Key::from_raw(&end).into_encoded());

        let pd_client = TestPdClient::new(1, false);
        pd_client.set_bootstrap(true);
        for index in 0..region_count {
            let mut leader = Peer::default();
            leader.set_id(index as u64 + 1);
            leader.set_store_id(1);
            let mut region = Region::default();
            region.set_id(index as u64 + 1);
            region.set_start_key(boundaries[index].clone());
            region.set_end_key(boundaries[index + 1].clone());
            region.mut_peers().push(leader.clone());
            pd_client.add_region(&region);
            pd_client
                .region_heartbeat(
                    1,
                    region,
                    leader,
                    pd_client::RegionStat::default(),
                    None,
                    None,
                )
                .await
                .unwrap();
        }

        let regions = scan_source_regions(&pd_client, keyspace_id).await.unwrap();
        assert_eq!(regions.len(), region_count);
        assert_eq!(regions.first().unwrap().0.get_start_key(), boundaries[0]);
        assert_eq!(
            regions.last().unwrap().0.get_end_key(),
            boundaries[region_count]
        );
    }

    #[test]
    fn test_select_files_to_retain_is_typed_and_deduplicated() {
        let file = |id, ftype| TableFile {
            id,
            ftype,
            shard_id: 1,
            size: 10,
        };
        let target = vec![
            file(1, FileType::Sst),
            file(1, FileType::Sst),
            file(1, FileType::Blob),
            file(2, FileType::TxnChunk),
        ];
        let source = HashSet::from([(FileType::Sst, 1), (FileType::TxnChunk, 2)]);

        let retained = select_files_to_retain(target, &source);
        assert_eq!(retained.len(), 1);
        assert_eq!(retained[0].id, 1);
        assert_eq!(retained[0].ftype, FileType::Blob);
    }
}
