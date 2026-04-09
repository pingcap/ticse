// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    cmp::Ordering,
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::{Arc, Mutex},
    time::Duration,
};

use async_trait::async_trait;
use futures::{SinkExt, TryStreamExt};
use grpcio::{ChannelBuilder, ClientDuplexReceiver, ClientDuplexSender, Environment, WriteFlags};
use kvproto::{
    cdcpb::{
        self, ChangeDataClient, ChangeDataEvent, ChangeDataRequest, ChangeDataRequestDeregister,
        ChangeDataRequestKvApi, ChangeDataRequestRegister,
    },
    kvrpcpb::ExtraOp,
    metapb, pdpb,
};
use pd_client::{PdClient, RegionInfo};
use spfresh::tikv_row_vector::encode_table_row_key_prefix;
use thiserror::Error;
use tikv_util::codec::bytes::encode_bytes;

use crate::{
    spfresh_cdc_row::{ParseError, parse_cdc_row_event},
    spfresh_incremental::{
        ApplyOutcome, IndexIncrementalUpdater, LeaseRenewal, RowChange, UpdaterError,
    },
};

#[allow(dead_code)]
#[derive(Clone)]
pub(crate) struct StoreCache<T> {
    inner: Arc<Mutex<HashMap<u64, T>>>,
}

impl<T> Default for StoreCache<T> {
    fn default() -> Self {
        Self {
            inner: Arc::new(Mutex::new(HashMap::new())),
        }
    }
}

#[allow(dead_code)]
impl<T> StoreCache<T> {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn shared(&self) -> Arc<Mutex<HashMap<u64, T>>> {
        Arc::clone(&self.inner)
    }

    pub(crate) fn insert(&self, store_id: u64, value: T) -> Option<T> {
        self.inner.lock().unwrap().insert(store_id, value)
    }

    pub(crate) fn remove(&self, store_id: u64) -> Option<T> {
        self.inner.lock().unwrap().remove(&store_id)
    }
}

#[allow(dead_code)]
impl<T: Clone> StoreCache<T> {
    pub(crate) fn get(&self, store_id: u64) -> Option<T> {
        self.inner.lock().unwrap().get(&store_id).cloned()
    }
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct PlannedRegion {
    pub region_id: u64,
    pub region_epoch: metapb::RegionEpoch,
    pub leader_store_id: Option<u64>,
    pub start_key: Vec<u8>,
    pub end_key: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RegionSubscriptionState {
    pub request_id: u64,
    pub resolved_ts: u64,
    pub healthy: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RegionRetryDecision {
    Ignore,
    RetryRegion,
    RescanObservedRange,
}

pub(crate) fn plan_regions_for_table(
    keyspace_id: u32,
    table_id: i64,
    pd_regions: &[pdpb::Region],
) -> Vec<PlannedRegion> {
    let (_, observed_start_key, observed_end_key) =
        observed_table_row_key_range(keyspace_id, table_id);
    let mut planned_regions = Vec::new();

    for pd_region in pd_regions {
        if !pd_region.has_region() {
            continue;
        }

        let region = pd_region.get_region();
        let start_key = max_start_key(region.get_start_key(), &observed_start_key);
        let end_key = min_end_key(region.get_end_key(), &observed_end_key);
        if !key_range_overlaps(&start_key, &end_key) {
            continue;
        }

        planned_regions.push(PlannedRegion {
            region_id: region.get_id(),
            region_epoch: region.get_region_epoch().clone(),
            leader_store_id: pd_region
                .has_leader()
                .then(|| pd_region.get_leader().get_store_id()),
            start_key,
            end_key,
        });
    }

    planned_regions.sort_by(|lhs, rhs| {
        lhs.start_key
            .cmp(&rhs.start_key)
            .then_with(|| lhs.end_key.cmp(&rhs.end_key))
            .then_with(|| lhs.region_id.cmp(&rhs.region_id))
    });
    planned_regions
}

pub(crate) fn build_register_request(
    planned_region: &PlannedRegion,
    request_id: u64,
    checkpoint_ts: u64,
    cluster_id: u64,
    ticdc_version: &str,
) -> ChangeDataRequest {
    let mut header = cdcpb::Header::new();
    header.set_cluster_id(cluster_id);
    header.set_ticdc_version(ticdc_version.to_owned());

    let mut request = ChangeDataRequest::new();
    request.set_header(header);
    request.set_region_id(planned_region.region_id);
    request.set_region_epoch(planned_region.region_epoch.clone());
    request.set_checkpoint_ts(checkpoint_ts);
    request.set_start_key(planned_region.start_key.clone());
    request.set_end_key(planned_region.end_key.clone());
    request.set_request_id(request_id);
    request.set_extra_op(ExtraOp::ReadOldValue);
    request.set_kv_api(ChangeDataRequestKvApi::TiDb);
    request.set_register(ChangeDataRequestRegister::new());
    request
}

pub(crate) fn aggregate_global_watermark(
    applied_base_ts: u64,
    subscriptions: &[RegionSubscriptionState],
) -> u64 {
    let mut watermark: Option<u64> = None;
    for subscription in subscriptions {
        let candidate = if subscription.healthy {
            subscription.resolved_ts.max(applied_base_ts)
        } else {
            applied_base_ts
        };
        watermark = Some(match watermark {
            Some(current) => current.min(candidate),
            None => candidate,
        });
    }
    watermark.unwrap_or(applied_base_ts)
}

pub(crate) fn classify_region_error(error: &cdcpb::Error) -> RegionRetryDecision {
    if error.has_not_leader() {
        return RegionRetryDecision::RetryRegion;
    }
    if error.has_epoch_not_match() || error.has_region_not_found() {
        return RegionRetryDecision::RescanObservedRange;
    }
    RegionRetryDecision::Ignore
}

fn build_deregister_request(
    region_id: u64,
    request_id: u64,
    cluster_id: u64,
    ticdc_version: &str,
) -> ChangeDataRequest {
    let mut header = cdcpb::Header::new();
    header.set_cluster_id(cluster_id);
    header.set_ticdc_version(ticdc_version.to_owned());

    let mut request = ChangeDataRequest::new();
    request.set_header(header);
    request.set_region_id(region_id);
    request.set_request_id(request_id);
    request.set_deregister(ChangeDataRequestDeregister::new());
    request
}

#[allow(dead_code)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RetryPolicy {
    initial_backoff: Duration,
    max_backoff: Duration,
    scan_page_size: usize,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            initial_backoff: Duration::from_millis(200),
            max_backoff: Duration::from_secs(3),
            scan_page_size: 128,
        }
    }
}

impl RetryPolicy {
    fn backoff_for_attempt(self, attempt: u32) -> Duration {
        let initial_ms = self.initial_backoff.as_millis() as u64;
        let max_ms = self.max_backoff.as_millis() as u64;
        let multiplier = 1u64 << attempt.min(8);
        Duration::from_millis(initial_ms.saturating_mul(multiplier).min(max_ms))
    }
}

#[allow(dead_code)]
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ActiveRegionSubscription {
    planned_region: PlannedRegion,
    state: RegionSubscriptionState,
    retry_attempts: u32,
}

#[allow(dead_code)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RegionFollowUp {
    RetryRegion { region_id: u64, backoff: Duration },
    RescanObservedRange,
}

#[allow(dead_code)]
#[derive(Debug, Default, Clone, PartialEq)]
pub(crate) struct RegionPlanDelta {
    to_register: Vec<ActiveRegionSubscription>,
    to_deregister: Vec<ActiveRegionSubscription>,
    reused_region_ids: Vec<u64>,
}

fn next_request_id(next_request_id: &mut u64) -> u64 {
    let request_id = *next_request_id;
    *next_request_id = next_request_id.saturating_add(1);
    request_id
}

fn new_active_subscription(
    planned_region: PlannedRegion,
    applied_base_ts: u64,
    next_request_id_alloc: &mut u64,
) -> ActiveRegionSubscription {
    ActiveRegionSubscription {
        planned_region,
        state: RegionSubscriptionState {
            request_id: next_request_id(next_request_id_alloc),
            resolved_ts: applied_base_ts,
            healthy: true,
        },
        retry_attempts: 0,
    }
}

#[allow(dead_code)]
pub(crate) fn reconcile_region_plans(
    active_subscriptions: &mut BTreeMap<u64, ActiveRegionSubscription>,
    planned_regions: Vec<PlannedRegion>,
    applied_base_ts: u64,
    next_request_id: &mut u64,
) -> RegionPlanDelta {
    let mut incoming_regions = BTreeMap::new();
    for planned_region in planned_regions {
        incoming_regions.insert(planned_region.region_id, planned_region);
    }

    let existing_region_ids: Vec<u64> = active_subscriptions.keys().copied().collect();
    let mut delta = RegionPlanDelta::default();
    for region_id in existing_region_ids {
        let remove_existing = match (
            active_subscriptions.get(&region_id),
            incoming_regions.get(&region_id),
        ) {
            (Some(existing), Some(incoming)) => {
                existing.planned_region != *incoming || !existing.state.healthy
            }
            (Some(_), None) => true,
            _ => false,
        };
        if remove_existing {
            if let Some(subscription) = active_subscriptions.remove(&region_id) {
                delta.to_deregister.push(subscription);
            }
        }
    }

    for (region_id, planned_region) in incoming_regions {
        match active_subscriptions.get(&region_id) {
            Some(existing) if existing.planned_region == planned_region => {
                delta.reused_region_ids.push(region_id);
            }
            _ => {
                let subscription =
                    new_active_subscription(planned_region, applied_base_ts, next_request_id);
                active_subscriptions.insert(region_id, subscription.clone());
                delta.to_register.push(subscription);
            }
        }
    }

    delta.reused_region_ids.sort_unstable();
    delta
}

fn apply_top_level_resolved_ts(
    subscriptions: &mut BTreeMap<u64, ActiveRegionSubscription>,
    resolved_ts: &cdcpb::ResolvedTs,
) -> bool {
    let mut updated = false;
    for region_id in resolved_ts.get_regions() {
        let Some(subscription) = subscriptions.get_mut(region_id) else {
            continue;
        };
        if subscription.state.request_id != resolved_ts.get_request_id() {
            continue;
        }
        subscription.state.healthy = true;
        subscription.state.resolved_ts = subscription.state.resolved_ts.max(resolved_ts.get_ts());
        subscription.retry_attempts = 0;
        updated = true;
    }
    updated
}

fn rotate_request_id_for_retry(
    subscription: &mut ActiveRegionSubscription,
    next_request_id_alloc: &mut u64,
) {
    subscription.state.request_id = next_request_id(next_request_id_alloc);
}

#[allow(dead_code)]
pub(crate) fn apply_region_error_to_subscription(
    subscription: &mut ActiveRegionSubscription,
    applied_base_ts: u64,
    error: &cdcpb::Error,
    retry_policy: RetryPolicy,
) -> Option<RegionFollowUp> {
    subscription.state.healthy = false;
    subscription.state.resolved_ts = applied_base_ts;
    match classify_region_error(error) {
        RegionRetryDecision::RetryRegion => {
            if error.get_not_leader().has_leader() {
                subscription.planned_region.leader_store_id =
                    Some(error.get_not_leader().get_leader().get_store_id());
            }
            let backoff = retry_policy.backoff_for_attempt(subscription.retry_attempts);
            subscription.retry_attempts = subscription.retry_attempts.saturating_add(1);
            Some(RegionFollowUp::RetryRegion {
                region_id: subscription.planned_region.region_id,
                backoff,
            })
        }
        RegionRetryDecision::RescanObservedRange => Some(RegionFollowUp::RescanObservedRange),
        RegionRetryDecision::Ignore => None,
    }
}

fn prepare_retry_reregister(
    subscription: &mut ActiveRegionSubscription,
    applied_base_ts: u64,
    next_request_id_alloc: &mut u64,
) {
    rotate_request_id_for_retry(subscription, next_request_id_alloc);
    subscription.state.healthy = false;
    subscription.state.resolved_ts = applied_base_ts;
}

#[async_trait]
pub(crate) trait IncrementalApply: Send {
    async fn push_row(&mut self, change: RowChange) -> Result<(), UpdaterError>;
    fn push_resolved_ts(&mut self, resolved_ts: u64);
    async fn apply_ready(&mut self, lease: LeaseRenewal) -> Result<ApplyOutcome, UpdaterError>;
    fn applied_base_ts(&self) -> u64;
    fn buffered_events(&self) -> usize;
    fn buffered_bytes(&self) -> usize;
    fn pending_fixups(&self) -> usize {
        0
    }
}

#[async_trait]
impl IncrementalApply for IndexIncrementalUpdater {
    async fn push_row(&mut self, change: RowChange) -> Result<(), UpdaterError> {
        IndexIncrementalUpdater::push_row(self, change).await
    }

    fn push_resolved_ts(&mut self, resolved_ts: u64) {
        IndexIncrementalUpdater::push_resolved_ts(self, resolved_ts);
    }

    async fn apply_ready(&mut self, lease: LeaseRenewal) -> Result<ApplyOutcome, UpdaterError> {
        IndexIncrementalUpdater::apply_ready(self, lease).await
    }

    fn applied_base_ts(&self) -> u64 {
        IndexIncrementalUpdater::applied_base_ts(self)
    }

    fn buffered_events(&self) -> usize {
        IndexIncrementalUpdater::buffered_events(self)
    }

    fn buffered_bytes(&self) -> usize {
        IndexIncrementalUpdater::buffered_bytes(self)
    }

    fn pending_fixups(&self) -> usize {
        IndexIncrementalUpdater::pending_fixups(self)
    }
}

#[allow(dead_code)]
pub(crate) async fn maybe_apply_global_watermark<U: IncrementalApply>(
    updater: &mut U,
    last_pushed_watermark: &mut u64,
    subscriptions: &BTreeMap<u64, ActiveRegionSubscription>,
    lease: LeaseRenewal,
) -> Result<ApplyOutcome, SubscriptionRuntimeError> {
    let applied_base_ts = updater.applied_base_ts();
    let mut effective_watermark: Option<u64> = None;
    for subscription in subscriptions.values() {
        let candidate = if subscription.state.healthy {
            subscription.state.resolved_ts.max(applied_base_ts)
        } else {
            applied_base_ts
        };
        effective_watermark = Some(match effective_watermark {
            Some(current) => current.min(candidate),
            None => candidate,
        });
    }
    let effective_watermark = effective_watermark.unwrap_or(applied_base_ts);

    if effective_watermark > *last_pushed_watermark {
        updater.push_resolved_ts(effective_watermark);
        *last_pushed_watermark = effective_watermark;
    }

    // The updater watermark is monotonic, so once a region becomes unhealthy we
    // must stop calling `apply_ready` until the effective global watermark
    // catches back up to the last pushed value.
    if effective_watermark < *last_pushed_watermark {
        return Ok(ApplyOutcome::NoProgress);
    }

    Ok(updater.apply_ready(lease).await?)
}

#[allow(dead_code)]
#[derive(Debug, Error)]
pub(crate) enum SubscriptionRuntimeError {
    #[error("pd error: {0}")]
    Pd(#[from] pd_client::Error),
    #[error("grpc error: {0}")]
    Grpc(#[from] grpcio::Error),
    #[error("cdc row parse error: {0}")]
    Parse(#[from] ParseError),
    #[error("incremental updater error: {0}")]
    Updater(#[from] UpdaterError),
    #[error("observed range scan made no progress from start key {0:?}")]
    ScanStalled(Vec<u8>),
    #[error("region {0} has no leader store")]
    MissingLeaderStore(u64),
}

#[allow(dead_code)]
struct GrpcStoreConnection {
    addr: String,
    client: ChangeDataClient,
    request_tx: ClientDuplexSender<ChangeDataRequest>,
    event_rx: ClientDuplexReceiver<ChangeDataEvent>,
}

impl GrpcStoreConnection {
    fn connect(
        env: Arc<Environment>,
        pd: &Arc<dyn PdClient>,
        addr: String,
    ) -> Result<Self, SubscriptionRuntimeError> {
        let channel = pd.get_security_mgr().connect(
            ChannelBuilder::new(env)
                .max_receive_message_len(-1)
                .max_send_message_len(-1),
            &addr,
        );
        let client = ChangeDataClient::new(channel);
        let (request_tx, event_rx) = client.event_feed_v2()?;
        Ok(Self {
            addr,
            client,
            request_tx,
            event_rx,
        })
    }

    async fn send_request(
        &mut self,
        request: ChangeDataRequest,
    ) -> Result<(), SubscriptionRuntimeError> {
        self.request_tx
            .send((request, WriteFlags::default()))
            .await?;
        Ok(())
    }

    async fn next_event(&mut self) -> Result<Option<ChangeDataEvent>, SubscriptionRuntimeError> {
        Ok(self.event_rx.try_next().await?)
    }
}

#[allow(dead_code)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RuntimeEventOutcome {
    pub apply_outcome: ApplyOutcome,
    pub follow_ups: Vec<RegionFollowUp>,
}

#[allow(dead_code)]
pub(crate) struct SpfreshCdcSubscriptionTask<U = IndexIncrementalUpdater>
where
    U: IncrementalApply,
{
    pd: Arc<dyn PdClient>,
    grpc_env: Arc<Environment>,
    keyspace_id: u32,
    table_id: i64,
    vector_column_id: i64,
    row_prefix: Vec<u8>,
    observed_start_key: Vec<u8>,
    observed_end_key: Vec<u8>,
    cluster_id: u64,
    ticdc_version: String,
    retry_policy: RetryPolicy,
    next_request_id: u64,
    rescan_requested: bool,
    last_pushed_watermark: u64,
    updater: U,
    regions: BTreeMap<u64, ActiveRegionSubscription>,
    store_addrs: StoreCache<String>,
    store_connections: StoreCache<GrpcStoreConnection>,
}

#[allow(dead_code)]
impl<U> SpfreshCdcSubscriptionTask<U>
where
    U: IncrementalApply,
{
    pub(crate) fn new(
        pd: Arc<dyn PdClient>,
        grpc_env: Arc<Environment>,
        keyspace_id: u32,
        table_id: i64,
        vector_column_id: i64,
        ticdc_version: impl Into<String>,
        next_request_id: u64,
        updater: U,
    ) -> Result<Self, SubscriptionRuntimeError> {
        let cluster_id = pd.get_cluster_id()?;
        let (row_prefix, observed_start_key, observed_end_key) =
            observed_table_row_key_range(keyspace_id, table_id);
        let last_pushed_watermark = updater.applied_base_ts();
        Ok(Self {
            pd,
            grpc_env,
            keyspace_id,
            table_id,
            vector_column_id,
            row_prefix,
            observed_start_key,
            observed_end_key,
            cluster_id,
            ticdc_version: ticdc_version.into(),
            retry_policy: RetryPolicy::default(),
            next_request_id,
            rescan_requested: false,
            last_pushed_watermark,
            updater,
            regions: BTreeMap::new(),
            store_addrs: StoreCache::new(),
            store_connections: StoreCache::new(),
        })
    }

    pub(crate) fn applied_base_ts(&self) -> u64 {
        self.updater.applied_base_ts()
    }

    pub(crate) fn buffered_events(&self) -> usize {
        self.updater.buffered_events()
    }

    pub(crate) fn buffered_bytes(&self) -> usize {
        self.updater.buffered_bytes()
    }

    pub(crate) fn pending_fixups(&self) -> usize {
        self.updater.pending_fixups()
    }

    pub(crate) fn global_resolved_ts(&self) -> u64 {
        self.last_pushed_watermark
    }

    pub(crate) fn leader_store_ids(&self) -> Vec<u64> {
        self.regions
            .values()
            .filter_map(|subscription| subscription.planned_region.leader_store_id)
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect()
    }

    pub(crate) fn take_rescan_requested(&mut self) -> bool {
        let requested = self.rescan_requested;
        self.rescan_requested = false;
        requested
    }

    pub(crate) fn regions(&self) -> &BTreeMap<u64, ActiveRegionSubscription> {
        &self.regions
    }

    pub(crate) async fn refresh_observed_range(
        &mut self,
    ) -> Result<RegionPlanDelta, SubscriptionRuntimeError> {
        let planned_regions = self.scan_observed_range().await?;
        let delta = reconcile_region_plans(
            &mut self.regions,
            planned_regions,
            self.updater.applied_base_ts(),
            &mut self.next_request_id,
        );

        for subscription in &delta.to_deregister {
            self.deregister_region(subscription).await?;
        }
        for subscription in &delta.to_register {
            self.register_region(subscription).await?;
        }
        self.rescan_requested = false;
        Ok(delta)
    }

    pub(crate) async fn retry_region(
        &mut self,
        region_id: u64,
    ) -> Result<Option<RegionFollowUp>, SubscriptionRuntimeError> {
        let Some(current) = self.regions.get(&region_id).cloned() else {
            return Ok(None);
        };
        let Some(refreshed_region) = self.refresh_region_from_pd(&current.planned_region).await?
        else {
            self.rescan_requested = true;
            return Ok(Some(RegionFollowUp::RescanObservedRange));
        };
        if refreshed_region.region_id != current.planned_region.region_id
            || refreshed_region.start_key != current.planned_region.start_key
            || refreshed_region.end_key != current.planned_region.end_key
        {
            self.rescan_requested = true;
            return Ok(Some(RegionFollowUp::RescanObservedRange));
        }

        let applied_base_ts = self.updater.applied_base_ts();
        let updated = {
            let entry = self.regions.get_mut(&region_id).expect("region must exist");
            entry.planned_region = refreshed_region;
            prepare_retry_reregister(entry, applied_base_ts, &mut self.next_request_id);
            entry.clone()
        };
        self.register_region(&updated).await?;
        Ok(None)
    }

    pub(crate) async fn poll_store_once(
        &mut self,
        store_id: u64,
        lease: LeaseRenewal,
    ) -> Result<Option<RuntimeEventOutcome>, SubscriptionRuntimeError> {
        let Some(mut connection) = self.take_store_connection(store_id).await? else {
            return Ok(None);
        };
        let event = connection.next_event().await?;
        self.store_connections.insert(store_id, connection);
        match event {
            Some(change_data_event) => Ok(Some(
                self.handle_change_data_event(&change_data_event, lease)
                    .await?,
            )),
            None => Ok(None),
        }
    }

    pub(crate) async fn handle_change_data_event(
        &mut self,
        change_data_event: &ChangeDataEvent,
        lease: LeaseRenewal,
    ) -> Result<RuntimeEventOutcome, SubscriptionRuntimeError> {
        let mut follow_ups = Vec::new();
        let mut should_update_watermark = false;

        if change_data_event.has_resolved_ts() {
            should_update_watermark |=
                apply_top_level_resolved_ts(&mut self.regions, change_data_event.get_resolved_ts());
        }

        for event in change_data_event.get_events() {
            let Some(subscription) = self.regions.get_mut(&event.get_region_id()) else {
                continue;
            };
            if subscription.state.request_id != event.get_request_id() {
                continue;
            }
            if event.has_error() {
                if let Some(follow_up) = apply_region_error_to_subscription(
                    subscription,
                    self.updater.applied_base_ts(),
                    event.get_error(),
                    self.retry_policy,
                ) {
                    if matches!(follow_up, RegionFollowUp::RescanObservedRange) {
                        self.rescan_requested = true;
                    }
                    follow_ups.push(follow_up);
                    should_update_watermark = true;
                }
                continue;
            }

            subscription.state.healthy = true;
            subscription.retry_attempts = 0;
            if event.has_entries() {
                for row in event.get_entries().get_entries() {
                    if let Some(parsed) =
                        parse_cdc_row_event(row.clone(), &self.row_prefix, self.vector_column_id)?
                    {
                        self.updater.push_row(parsed.change).await?;
                    }
                }
            }
            if event.has_resolved_ts() {
                subscription.state.resolved_ts =
                    subscription.state.resolved_ts.max(event.get_resolved_ts());
                should_update_watermark = true;
            }
        }

        let apply_outcome = if should_update_watermark {
            maybe_apply_global_watermark(
                &mut self.updater,
                &mut self.last_pushed_watermark,
                &self.regions,
                lease,
            )
            .await?
        } else {
            ApplyOutcome::NoProgress
        };

        Ok(RuntimeEventOutcome {
            apply_outcome,
            follow_ups,
        })
    }

    async fn scan_observed_range(&self) -> Result<Vec<PlannedRegion>, SubscriptionRuntimeError> {
        let mut scan_start = self.observed_start_key.clone();
        let mut pd_regions = Vec::new();
        while scan_start < self.observed_end_key {
            let regions = self
                .pd
                .scan_regions(
                    scan_start.clone(),
                    self.observed_end_key.clone(),
                    self.retry_policy.scan_page_size,
                )
                .await?;
            if regions.is_empty() {
                break;
            }

            let mut next_scan_start = None;
            for region in regions {
                if !region.has_region() {
                    continue;
                }
                let region_end = region.get_region().get_end_key().to_vec();
                pd_regions.push(region);
                if region_end.is_empty() || region_end >= self.observed_end_key {
                    next_scan_start = Some(self.observed_end_key.clone());
                    break;
                }
                if region_end > scan_start {
                    next_scan_start = Some(region_end);
                }
            }

            match next_scan_start {
                Some(next_start) if next_start > scan_start => scan_start = next_start,
                Some(_) | None => return Err(SubscriptionRuntimeError::ScanStalled(scan_start)),
            }
        }

        Ok(plan_regions_for_table(
            self.keyspace_id,
            self.table_id,
            &pd_regions,
        ))
    }

    async fn refresh_region_from_pd(
        &self,
        planned_region: &PlannedRegion,
    ) -> Result<Option<PlannedRegion>, SubscriptionRuntimeError> {
        let region_info = self
            .pd
            .get_region_info_async(&planned_region.start_key)
            .await?;
        Ok(planned_region_from_info(
            &self.observed_start_key,
            &self.observed_end_key,
            region_info,
        ))
    }

    async fn register_region(
        &mut self,
        subscription: &ActiveRegionSubscription,
    ) -> Result<(), SubscriptionRuntimeError> {
        let request = build_register_request(
            &subscription.planned_region,
            subscription.state.request_id,
            self.updater.applied_base_ts(),
            self.cluster_id,
            &self.ticdc_version,
        );
        self.send_request_to_region(&subscription.planned_region, request)
            .await
    }

    async fn deregister_region(
        &mut self,
        subscription: &ActiveRegionSubscription,
    ) -> Result<(), SubscriptionRuntimeError> {
        let request = build_deregister_request(
            subscription.planned_region.region_id,
            subscription.state.request_id,
            self.cluster_id,
            &self.ticdc_version,
        );
        self.send_request_to_region(&subscription.planned_region, request)
            .await
    }

    async fn send_request_to_region(
        &mut self,
        planned_region: &PlannedRegion,
        request: ChangeDataRequest,
    ) -> Result<(), SubscriptionRuntimeError> {
        let store_id =
            planned_region
                .leader_store_id
                .ok_or(SubscriptionRuntimeError::MissingLeaderStore(
                    planned_region.region_id,
                ))?;
        let mut connection = self.take_store_connection(store_id).await?.ok_or(
            SubscriptionRuntimeError::MissingLeaderStore(planned_region.region_id),
        )?;
        connection.send_request(request).await?;
        self.store_connections.insert(store_id, connection);
        Ok(())
    }

    async fn take_store_connection(
        &mut self,
        store_id: u64,
    ) -> Result<Option<GrpcStoreConnection>, SubscriptionRuntimeError> {
        if let Some(connection) = self.store_connections.remove(store_id) {
            return Ok(Some(connection));
        }

        let addr = if let Some(addr) = self.store_addrs.get(store_id) {
            addr
        } else {
            let store = self.pd.get_store(store_id)?;
            self.store_addrs.insert(store_id, store.address.clone());
            store.address
        };
        Ok(Some(GrpcStoreConnection::connect(
            self.grpc_env.clone(),
            &self.pd,
            addr,
        )?))
    }
}

impl SpfreshCdcSubscriptionTask<IndexIncrementalUpdater> {
    pub(crate) fn kv_store(&self) -> &Arc<spfresh::kvstore::KvStore> {
        self.updater.kv_store()
    }

    pub(crate) fn owner_id(&self) -> u64 {
        self.updater.owner_id()
    }
}

fn planned_region_from_info(
    observed_start: &[u8],
    observed_end: &[u8],
    region_info: RegionInfo,
) -> Option<PlannedRegion> {
    let start_key = max_start_key(region_info.region.get_start_key(), observed_start);
    let end_key = min_end_key(region_info.region.get_end_key(), observed_end);
    if !key_range_overlaps(&start_key, &end_key) {
        return None;
    }
    Some(PlannedRegion {
        region_id: region_info.region.get_id(),
        region_epoch: region_info.region.get_region_epoch().clone(),
        leader_store_id: region_info.leader.map(|leader| leader.get_store_id()),
        start_key,
        end_key,
    })
}

fn max_start_key(region_start: &[u8], observed_start: &[u8]) -> Vec<u8> {
    match region_start.cmp(observed_start) {
        Ordering::Less => observed_start.to_vec(),
        _ => region_start.to_vec(),
    }
}

fn min_end_key(region_end: &[u8], observed_end: &[u8]) -> Vec<u8> {
    if region_end.is_empty() || region_end > observed_end {
        observed_end.to_vec()
    } else {
        region_end.to_vec()
    }
}

fn key_range_overlaps(start_key: &[u8], end_key: &[u8]) -> bool {
    start_key < end_key
}

fn observed_table_row_key_range(keyspace_id: u32, table_id: i64) -> (Vec<u8>, Vec<u8>, Vec<u8>) {
    let row_prefix = encode_table_row_key_prefix(keyspace_id, table_id);
    let row_prefix_next = prefix_next(row_prefix.clone());
    (
        row_prefix.clone(),
        encode_bytes(&row_prefix),
        encode_bytes(&row_prefix_next),
    )
}

fn prefix_next(mut key: Vec<u8>) -> Vec<u8> {
    // `cloud_worker` does not directly depend on `tidb_query_common`,
    // so keep a local equivalent of `convert_to_prefix_next`.
    if key.is_empty() {
        key.push(0);
        return key;
    }

    let mut index = key.len() - 1;
    loop {
        if key[index] == u8::MAX {
            key[index] = 0;
        } else {
            key[index] += 1;
            return key;
        }
        if index == 0 {
            for byte in &mut key {
                *byte = u8::MAX;
            }
            key.push(0);
            return key;
        }
        index -= 1;
    }
}

#[cfg(test)]
mod tests {
    use kvproto::{errorpb, metapb::PeerRole};
    use tikv_util::codec::bytes::encode_bytes;
    use txn_types::Key;

    use super::*;

    #[test]
    fn test_plan_regions_for_table_covers_range_deterministically() {
        let (row_prefix, observed_start_key, observed_end_key) =
            observed_table_row_key_range(7, 42);
        let split_1 = key_with_suffix(&row_prefix, &[0x10]);
        let split_2 = key_with_suffix(&row_prefix, &[0x20]);

        let plans = plan_regions_for_table(
            7,
            42,
            &[
                pd_region(3, encode_bytes(&split_2), Vec::new(), 33),
                pd_region(1, Vec::new(), encode_bytes(&split_1), 11),
                pd_region(2, encode_bytes(&split_1), encode_bytes(&split_2), 22),
            ],
        );

        assert_eq!(
            plans,
            vec![
                PlannedRegion {
                    region_id: 1,
                    region_epoch: region_epoch(10, 100),
                    leader_store_id: Some(11),
                    start_key: observed_start_key.clone(),
                    end_key: encode_bytes(&split_1),
                },
                PlannedRegion {
                    region_id: 2,
                    region_epoch: region_epoch(20, 200),
                    leader_store_id: Some(22),
                    start_key: encode_bytes(&split_1),
                    end_key: encode_bytes(&split_2),
                },
                PlannedRegion {
                    region_id: 3,
                    region_epoch: region_epoch(30, 300),
                    leader_store_id: Some(33),
                    start_key: encode_bytes(&split_2),
                    end_key: observed_end_key,
                },
            ]
        );
    }

    #[test]
    fn test_plan_regions_for_table_builds_encoded_observed_range() {
        let raw_start = encode_table_row_key_prefix(7, 42);
        let raw_end = prefix_next(raw_start.clone());
        let raw_split = key_with_suffix(&raw_start, &[0x10]);

        let plans = plan_regions_for_table(
            7,
            42,
            &[
                pd_region(1, Vec::new(), encode_bytes(&raw_split), 11),
                pd_region(2, encode_bytes(&raw_split), encode_bytes(&raw_end), 22),
            ],
        );

        assert_eq!(plans.len(), 2);
        assert_eq!(plans[0].start_key, encode_bytes(&raw_start));
        assert_eq!(plans[0].end_key, encode_bytes(&raw_split));
        assert_eq!(plans[1].start_key, encode_bytes(&raw_split));
        assert_eq!(plans[1].end_key, encode_bytes(&raw_end));

        let request = build_register_request(&plans[0], 77, 88, 99, "ticdc-test");
        assert_eq!(
            Key::from_encoded(request.start_key).into_raw().unwrap(),
            raw_start
        );
        assert_eq!(
            Key::from_encoded(request.end_key).into_raw().unwrap(),
            raw_split
        );
    }

    #[test]
    fn test_build_register_request_sets_required_fields() {
        let planned_region = PlannedRegion {
            region_id: 81,
            region_epoch: region_epoch(9, 12),
            leader_store_id: Some(44),
            start_key: b"start".to_vec(),
            end_key: b"end".to_vec(),
        };

        let request = build_register_request(&planned_region, 777, 1234, 999, "ticdc-test");

        assert_eq!(request.region_id, 81);
        assert_eq!(request.get_region_epoch(), &region_epoch(9, 12));
        assert!(request.has_header());
        assert_eq!(request.checkpoint_ts, 1234);
        assert_eq!(request.start_key, b"start".to_vec());
        assert_eq!(request.end_key, b"end".to_vec());
        assert_eq!(request.request_id, 777);
        assert_eq!(request.extra_op, ExtraOp::ReadOldValue);
        assert_eq!(request.kv_api, ChangeDataRequestKvApi::TiDb);
        assert!(request.has_register());
        assert_eq!(request.get_header().get_cluster_id(), 999);
        assert_eq!(request.get_header().get_ticdc_version(), "ticdc-test");
    }

    #[test]
    fn test_aggregate_global_watermark_all_healthy_regions() {
        let watermark = aggregate_global_watermark(
            100,
            &[
                RegionSubscriptionState {
                    request_id: 1,
                    resolved_ts: 130,
                    healthy: true,
                },
                RegionSubscriptionState {
                    request_id: 2,
                    resolved_ts: 115,
                    healthy: true,
                },
                RegionSubscriptionState {
                    request_id: 3,
                    resolved_ts: 140,
                    healthy: true,
                },
            ],
        );

        assert_eq!(watermark, 115);
    }

    #[test]
    fn test_aggregate_global_watermark_uses_applied_base_when_region_is_unhealthy() {
        let watermark = aggregate_global_watermark(
            100,
            &[
                RegionSubscriptionState {
                    request_id: 1,
                    resolved_ts: 130,
                    healthy: true,
                },
                RegionSubscriptionState {
                    request_id: 2,
                    resolved_ts: 999,
                    healthy: false,
                },
            ],
        );

        assert_eq!(watermark, 100);
    }

    #[test]
    fn test_classify_region_error_retries_on_not_leader() {
        let mut not_leader = errorpb::NotLeader::new();
        not_leader.set_region_id(42);
        not_leader.set_leader(peer(9));

        let mut error = cdcpb::Error::new();
        error.set_not_leader(not_leader);

        assert_eq!(
            classify_region_error(&error),
            RegionRetryDecision::RetryRegion
        );
    }

    #[test]
    fn test_classify_region_error_rescans_on_epoch_not_match() {
        let mut epoch_not_match = errorpb::EpochNotMatch::new();
        epoch_not_match
            .mut_current_regions()
            .push(region_meta(42, b"a".to_vec(), b"b".to_vec()));

        let mut error = cdcpb::Error::new();
        error.set_epoch_not_match(epoch_not_match);

        assert_eq!(
            classify_region_error(&error),
            RegionRetryDecision::RescanObservedRange
        );
    }

    #[test]
    fn test_classify_region_error_rescans_on_region_not_found() {
        let mut region_not_found = errorpb::RegionNotFound::new();
        region_not_found.set_region_id(42);

        let mut error = cdcpb::Error::new();
        error.set_region_not_found(region_not_found);

        assert_eq!(
            classify_region_error(&error),
            RegionRetryDecision::RescanObservedRange
        );
    }

    #[test]
    fn test_not_leader_error_uses_retry_backoff_instead_of_rescan() {
        let mut subscription = active_subscription(
            PlannedRegion {
                region_id: 42,
                region_epoch: region_epoch(10, 100),
                leader_store_id: Some(11),
                start_key: b"a".to_vec(),
                end_key: b"b".to_vec(),
            },
            9,
            120,
            true,
        );
        let mut not_leader = errorpb::NotLeader::new();
        not_leader.set_region_id(42);
        not_leader.set_leader(peer(22));

        let mut error = cdcpb::Error::new();
        error.set_not_leader(not_leader);

        let follow_up = apply_region_error_to_subscription(
            &mut subscription,
            100,
            &error,
            RetryPolicy::default(),
        )
        .expect("not leader should request a retry");

        assert_eq!(
            follow_up,
            RegionFollowUp::RetryRegion {
                region_id: 42,
                backoff: RetryPolicy::default().backoff_for_attempt(0),
            }
        );
        assert_eq!(subscription.planned_region.leader_store_id, Some(22));
        assert!(!subscription.state.healthy);
        assert_eq!(subscription.state.resolved_ts, 100);
        assert_eq!(subscription.retry_attempts, 1);
    }

    #[test]
    fn test_retry_backoff_is_monotonic_and_capped() {
        let policy = RetryPolicy::default();
        let mut previous = Duration::from_millis(0);

        for attempt in 0..16 {
            let backoff = policy.backoff_for_attempt(attempt);
            assert!(backoff >= previous);
            assert!(backoff <= policy.max_backoff);
            previous = backoff;
        }

        assert_eq!(policy.backoff_for_attempt(16), policy.max_backoff);
    }

    #[test]
    fn test_epoch_not_match_requests_rescan_and_clamps_watermark() {
        let mut subscription = active_subscription(
            PlannedRegion {
                region_id: 42,
                region_epoch: region_epoch(10, 100),
                leader_store_id: Some(11),
                start_key: b"a".to_vec(),
                end_key: b"b".to_vec(),
            },
            9,
            180,
            true,
        );
        let mut epoch_not_match = errorpb::EpochNotMatch::new();
        epoch_not_match
            .mut_current_regions()
            .push(region_meta(43, b"a".to_vec(), b"c".to_vec()));

        let mut error = cdcpb::Error::new();
        error.set_epoch_not_match(epoch_not_match);

        let follow_up = apply_region_error_to_subscription(
            &mut subscription,
            100,
            &error,
            RetryPolicy::default(),
        )
        .expect("epoch not match should request a rescan");

        assert_eq!(follow_up, RegionFollowUp::RescanObservedRange);
        assert_eq!(subscription.state.resolved_ts, 100);
        assert!(!subscription.state.healthy);
        assert_eq!(
            aggregate_global_watermark(100, &[subscription.state.clone()]),
            100
        );
    }

    #[test]
    fn test_top_level_resolved_ts_ignores_stale_request_id() {
        let mut subscriptions = std::collections::BTreeMap::from([(
            42,
            active_subscription(
                PlannedRegion {
                    region_id: 42,
                    region_epoch: region_epoch(10, 100),
                    leader_store_id: Some(11),
                    start_key: b"a".to_vec(),
                    end_key: b"b".to_vec(),
                },
                9,
                120,
                false,
            ),
        )]);
        let mut resolved_ts = cdcpb::ResolvedTs::default();
        resolved_ts.ts = 180;
        resolved_ts.request_id = 8;
        *resolved_ts.mut_regions() = vec![42];

        let updated = apply_top_level_resolved_ts(&mut subscriptions, &resolved_ts);

        assert!(!updated);
        assert_eq!(
            subscriptions.get(&42).expect("subscription should remain"),
            &active_subscription(
                PlannedRegion {
                    region_id: 42,
                    region_epoch: region_epoch(10, 100),
                    leader_store_id: Some(11),
                    start_key: b"a".to_vec(),
                    end_key: b"b".to_vec(),
                },
                9,
                120,
                false,
            )
        );
    }

    #[test]
    fn test_reconcile_region_plans_reuses_identical_healthy_subscription() {
        let planned_region = PlannedRegion {
            region_id: 42,
            region_epoch: region_epoch(10, 100),
            leader_store_id: Some(11),
            start_key: b"a".to_vec(),
            end_key: b"b".to_vec(),
        };
        let mut active_subscriptions = std::collections::BTreeMap::from([(
            planned_region.region_id,
            active_subscription(planned_region.clone(), 9, 180, true),
        )]);
        let mut next_request_id = 10;

        let refresh = reconcile_region_plans(
            &mut active_subscriptions,
            vec![planned_region.clone()],
            100,
            &mut next_request_id,
        );

        assert!(refresh.to_register.is_empty());
        assert!(refresh.to_deregister.is_empty());
        assert_eq!(refresh.reused_region_ids, vec![42]);
        assert_eq!(next_request_id, 10);
        assert_eq!(active_subscriptions.len(), 1);
        assert_eq!(
            active_subscriptions
                .get(&42)
                .expect("subscription should remain")
                .state
                .request_id,
            9
        );
    }

    #[test]
    fn test_reconcile_region_plans_replaces_identical_unhealthy_subscription() {
        let planned_region = PlannedRegion {
            region_id: 42,
            region_epoch: region_epoch(10, 100),
            leader_store_id: Some(11),
            start_key: b"a".to_vec(),
            end_key: b"b".to_vec(),
        };
        let mut active_subscriptions = std::collections::BTreeMap::from([(
            planned_region.region_id,
            active_subscription(planned_region.clone(), 9, 180, false),
        )]);
        let mut next_request_id = 10;

        let refresh = reconcile_region_plans(
            &mut active_subscriptions,
            vec![planned_region.clone()],
            100,
            &mut next_request_id,
        );

        assert_eq!(refresh.to_deregister.len(), 1);
        assert_eq!(refresh.to_deregister[0].state.request_id, 9);
        assert_eq!(refresh.to_register.len(), 1);
        assert_eq!(refresh.to_register[0].planned_region, planned_region);
        assert_eq!(refresh.to_register[0].state.request_id, 10);
        assert_eq!(refresh.to_register[0].state.resolved_ts, 100);
        assert!(refresh.to_register[0].state.healthy);
        assert!(refresh.reused_region_ids.is_empty());
        assert_eq!(next_request_id, 11);
        assert_eq!(
            active_subscriptions
                .get(&42)
                .expect("subscription should be refreshed")
                .state
                .request_id,
            10
        );
    }

    #[test]
    fn test_retry_re_registration_rotates_request_id() {
        let planned_region = PlannedRegion {
            region_id: 42,
            region_epoch: region_epoch(10, 100),
            leader_store_id: Some(11),
            start_key: b"a".to_vec(),
            end_key: b"b".to_vec(),
        };
        let mut subscription = active_subscription(planned_region, 9, 180, false);
        subscription.retry_attempts = 3;
        let mut next_request_id = 10;

        rotate_request_id_for_retry(&mut subscription, &mut next_request_id);

        assert_eq!(subscription.state.request_id, 10);
        assert_eq!(subscription.state.resolved_ts, 180);
        assert!(!subscription.state.healthy);
        assert_eq!(subscription.retry_attempts, 3);
        assert_eq!(next_request_id, 11);
    }

    #[test]
    fn test_unhealthy_region_blocks_apply_until_watermark_recovers() {
        let mut updater = MockUpdater::new(100);
        let mut last_pushed_watermark = 160;
        let mut subscriptions = std::collections::BTreeMap::from([
            (
                1,
                active_subscription(
                    PlannedRegion {
                        region_id: 1,
                        region_epoch: region_epoch(10, 100),
                        leader_store_id: Some(11),
                        start_key: b"a".to_vec(),
                        end_key: b"b".to_vec(),
                    },
                    1,
                    160,
                    true,
                ),
            ),
            (
                2,
                active_subscription(
                    PlannedRegion {
                        region_id: 2,
                        region_epoch: region_epoch(20, 200),
                        leader_store_id: Some(22),
                        start_key: b"b".to_vec(),
                        end_key: b"c".to_vec(),
                    },
                    2,
                    170,
                    true,
                ),
            ),
        ]);
        subscriptions.get_mut(&2).unwrap().state.healthy = false;
        subscriptions.get_mut(&2).unwrap().state.resolved_ts = 999;

        let outcome = futures::executor::block_on(maybe_apply_global_watermark(
            &mut updater,
            &mut last_pushed_watermark,
            &subscriptions,
            LeaseRenewal {
                now_ts: 1,
                renewed_lease_expire_ts: 2,
            },
        ))
        .expect("watermark gating should not error");

        assert_eq!(outcome, ApplyOutcome::NoProgress);
        assert_eq!(last_pushed_watermark, 160);
        assert!(updater.pushed_resolved_ts.is_empty());
        assert_eq!(updater.apply_ready_calls, 0);
    }

    #[test]
    fn test_task_accessors_report_watermark_and_unique_leader_store_ids() {
        struct DummyPdClient;
        impl security::GetSecurityManager for DummyPdClient {}
        impl PdClient for DummyPdClient {}

        let mut regions = BTreeMap::new();
        regions.insert(
            1,
            active_subscription(
                PlannedRegion {
                    region_id: 1,
                    region_epoch: region_epoch(10, 100),
                    leader_store_id: Some(22),
                    start_key: b"a".to_vec(),
                    end_key: b"b".to_vec(),
                },
                1,
                150,
                true,
            ),
        );
        regions.insert(
            2,
            active_subscription(
                PlannedRegion {
                    region_id: 2,
                    region_epoch: region_epoch(20, 200),
                    leader_store_id: Some(11),
                    start_key: b"b".to_vec(),
                    end_key: b"c".to_vec(),
                },
                2,
                140,
                true,
            ),
        );
        regions.insert(
            3,
            active_subscription(
                PlannedRegion {
                    region_id: 3,
                    region_epoch: region_epoch(30, 300),
                    leader_store_id: Some(22),
                    start_key: b"c".to_vec(),
                    end_key: b"d".to_vec(),
                },
                3,
                160,
                true,
            ),
        );
        regions.insert(
            4,
            active_subscription(
                PlannedRegion {
                    region_id: 4,
                    region_epoch: region_epoch(40, 400),
                    leader_store_id: None,
                    start_key: b"d".to_vec(),
                    end_key: b"e".to_vec(),
                },
                4,
                170,
                true,
            ),
        );

        let task = SpfreshCdcSubscriptionTask {
            pd: Arc::new(DummyPdClient),
            grpc_env: Arc::new(Environment::new(1)),
            keyspace_id: 7,
            table_id: 42,
            vector_column_id: 1,
            row_prefix: encode_table_row_key_prefix(7, 42),
            observed_start_key: encode_bytes(&encode_table_row_key_prefix(7, 42)),
            observed_end_key: encode_bytes(&prefix_next(encode_table_row_key_prefix(7, 42))),
            cluster_id: 1,
            ticdc_version: "test".to_string(),
            retry_policy: RetryPolicy::default(),
            next_request_id: 10,
            rescan_requested: false,
            last_pushed_watermark: 155,
            updater: MockUpdater::new(100),
            regions,
            store_addrs: StoreCache::new(),
            store_connections: StoreCache::new(),
        };

        assert_eq!(task.global_resolved_ts(), 155);
        assert_eq!(task.leader_store_ids(), vec![11, 22]);
    }

    #[derive(Debug)]
    struct MockUpdater {
        applied_base_ts: u64,
        pushed_resolved_ts: Vec<u64>,
        apply_ready_calls: usize,
    }

    impl MockUpdater {
        fn new(applied_base_ts: u64) -> Self {
            Self {
                applied_base_ts,
                pushed_resolved_ts: Vec::new(),
                apply_ready_calls: 0,
            }
        }
    }

    #[async_trait::async_trait]
    impl IncrementalApply for MockUpdater {
        async fn push_row(
            &mut self,
            _change: crate::spfresh_incremental::RowChange,
        ) -> Result<(), crate::spfresh_incremental::UpdaterError> {
            Ok(())
        }

        fn push_resolved_ts(&mut self, resolved_ts: u64) {
            self.pushed_resolved_ts.push(resolved_ts);
        }

        async fn apply_ready(
            &mut self,
            _lease: LeaseRenewal,
        ) -> Result<ApplyOutcome, crate::spfresh_incremental::UpdaterError> {
            self.apply_ready_calls += 1;
            Ok(ApplyOutcome::NoProgress)
        }

        fn applied_base_ts(&self) -> u64 {
            self.applied_base_ts
        }

        fn buffered_events(&self) -> usize {
            0
        }

        fn buffered_bytes(&self) -> usize {
            0
        }
    }

    fn active_subscription(
        planned_region: PlannedRegion,
        request_id: u64,
        resolved_ts: u64,
        healthy: bool,
    ) -> ActiveRegionSubscription {
        ActiveRegionSubscription {
            planned_region,
            state: RegionSubscriptionState {
                request_id,
                resolved_ts,
                healthy,
            },
            retry_attempts: 0,
        }
    }

    fn key_with_suffix(prefix: &[u8], suffix: &[u8]) -> Vec<u8> {
        let mut key = prefix.to_vec();
        key.extend_from_slice(suffix);
        key
    }

    fn pd_region(
        id: u64,
        start_key: Vec<u8>,
        end_key: Vec<u8>,
        leader_store_id: u64,
    ) -> pdpb::Region {
        let mut region = pdpb::Region::new();
        region.set_region(region_meta(id, start_key, end_key));
        region.set_leader(peer(leader_store_id));
        region
    }

    fn region_meta(id: u64, start_key: Vec<u8>, end_key: Vec<u8>) -> metapb::Region {
        let mut region = metapb::Region::new();
        region.set_id(id);
        region.set_start_key(start_key);
        region.set_end_key(end_key);
        region.set_region_epoch(region_epoch(id * 10, id * 100));
        region
    }

    fn region_epoch(conf_ver: u64, version: u64) -> metapb::RegionEpoch {
        let mut epoch = metapb::RegionEpoch::new();
        epoch.set_conf_ver(conf_ver);
        epoch.set_version(version);
        epoch
    }

    fn peer(store_id: u64) -> metapb::Peer {
        let mut peer = metapb::Peer::new();
        peer.set_id(store_id * 10);
        peer.set_store_id(store_id);
        peer.set_role(PeerRole::Voter);
        peer.set_is_witness(false);
        peer
    }
}
