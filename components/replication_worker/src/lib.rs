// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

#![feature(let_chains)]

mod apply_observer;
mod delegate;
mod error;
mod kube;
mod metrics;
mod provisioned;
mod safepoint;
mod scheduler;
mod ticdc_util;
mod util;
mod wal;
mod wal_fetcher;
mod wal_spool;
mod worker;

use std::{collections::hash_map::Entry, sync::Arc};

use api_version::ApiV2;
use apply_observer::is_index_key;
pub use apply_observer::{CdcApplyObserver, RegionEvents};
use async_trait::async_trait;
use bytes::Bytes;
use cdc::{Conn, ConnId};
use collections::HashMap;
pub use error::{Error, Result};
use futures::{SinkExt, TryFutureExt, TryStreamExt, future};
use grpcio::{DuplexSink, RequestStream, RpcContext, RpcStatus, RpcStatusCode, UnarySink};
use http::StatusCode;
use kvengine::{
    LOCK_CF, Shard, ShardMeta, ShardTag, SnapAccess, WRITE_CF,
    table::{InnerKey, OwnedInnerKey, SnapVersion},
};
use kvproto::{
    cdcpb,
    cdcpb::{ChangeDataEvent, ChangeDataRequest},
    cdcpb_grpc::ChangeData,
    errorpb::EpochNotMatch,
    kvrpcpb::{
        GetRequest, GetResponse, ScanLockRequest, ScanLockResponse, ScanRequest, ScanResponse,
    },
    metapb,
    metapb::{NodeState, RegionEpoch},
    raft_cmdpb::AdminRequest,
    tikvpb_grpc::Tikv,
};
use merged_engine::{
    KeyspaceShardMetas, LoadShardsMode, MergedEngineConfig, PinnedShardPolicy,
    SharedIngestApplySummary,
};
#[cfg(feature = "testexport")]
pub use metrics::REP_SHARD_LOAD_TOTAL;
use pd_client::PdClient;
#[cfg(feature = "testexport")]
pub use provisioned::local_provider::LocalProvider;
use rfengine::RfEngine;
pub use scheduler::*;
use security::SecurityConfig;
use serde_derive::{Deserialize, Serialize};
use tikv::tikv_build_version;
use tikv_client::{
    Timestamp as TxnTimestamp, TimestampExt as _, TransactionClient as TxnClient,
    backoff::OPTIMISTIC_BACKOFF, transaction::ProtoLockInfo as TxnLockInfo,
};
use tikv_util::{
    box_err, box_try, config::ReadableDuration, debug, error, info, memory::MemoryQuota, warn,
};
use txn_types::{Lock, LockType, TimeStamp};
pub use wal::WalConfig;
pub use worker::{LazyLoadConfig, ReplicationWorker};

use crate::{
    delegate::{InitId, RequestId},
    metrics::{REP_LIVE_LOCKS, REP_RESOLVED_LOCKS},
};

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct ReplicationWorkerConfig {
    pub enabled: bool,

    pub grpc_addr: String,
    pub advertise_addr: String,

    // used for k8s mode.
    pub pd_sts_name: String,
    pub cdc_sts_name: String,
    pub namespace: String,

    /// The maximum concurrency for incremental scan.
    ///
    /// For default value 1024, the maximum memory usage of incremental scan is
    /// about:
    ///
    /// 1152(MB) = 128 * 1MB (in channel) + 1024 * 1MB (waiting for channel).
    pub incr_scan_concurrency_limit: usize,

    /// The interval to sync changes from WAL.
    pub sync_interval: ReadableDuration,
    pub report_region_interval: ReadableDuration,
    pub local_file_gc_timeout: ReadableDuration,

    /// The address keywords of stores to be skipped during replication.
    pub skip_store_addr_keywords: Vec<String>,
    /// The address keywords of stores to be included during replication.
    /// When non-empty, only stores matching this list are kept, and this list
    /// has higher priority than `skip_store_addr_keywords`.
    pub include_only_store_addr_keywords: Vec<String>,

    /// Whether to resolve locks in `kv_scan_lock`.
    pub enable_resolve_lock: bool,

    pub wal: WalConfig,
    pub safepoint: SafepointConfig,
    pub merged_engine: MergedEngineConfig,
    pub lazy_load: LazyLoadConfig,
}

impl Default for ReplicationWorkerConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            grpc_addr: "".to_string(),
            advertise_addr: "".to_string(),
            pd_sts_name: "".to_string(),
            cdc_sts_name: "".to_string(),
            namespace: "".to_string(),
            incr_scan_concurrency_limit: 1024,
            sync_interval: ReadableDuration::secs(3),
            report_region_interval: ReadableDuration::secs(60),
            local_file_gc_timeout: ReadableDuration::minutes(10),
            skip_store_addr_keywords: vec![],
            include_only_store_addr_keywords: vec![],
            enable_resolve_lock: false,
            wal: Default::default(),
            safepoint: Default::default(),
            merged_engine: Default::default(),
            lazy_load: Default::default(),
        }
    }
}

impl ReplicationWorkerConfig {
    pub fn override_from_env(&mut self) {
        Self::env_or_default("PD_STS_NAME", &mut self.pd_sts_name);
        Self::env_or_default("CDC_STS_NAME", &mut self.cdc_sts_name);
    }

    fn env_or_default(name: &str, val: &mut String) {
        if let Ok(v) = std::env::var(name) {
            *val = v;
        }
    }

    pub fn is_kube_mode(&self) -> bool {
        const K8S_SERVICE_HOST: &str = "KUBERNETES_SERVICE_HOST";

        !self.pd_sts_name.is_empty()
            && !self.cdc_sts_name.is_empty()
            && !self.namespace.is_empty()
            && std::env::var(K8S_SERVICE_HOST).is_ok()
    }
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct SafepointConfig {
    /// `gc_ttl` is the time-to-live when replication worker set service
    /// safepoint. It is defined the same as `gc-ttl` of TiCDC.
    pub gc_ttl: ReadableDuration,
    /// The time-to-live when replication worker set service safepoint during
    /// creating changefeed to ensure that the `start_ts` of the changefeed is
    /// available during changefeed initialization.
    ///
    /// The value should not be too small, or the safepoint will expire before
    /// changefeed initialized.
    ///
    /// And the value should not be too large, as we do not remove the safepoint
    /// for easier.
    pub create_changefeed_gc_ttl: ReadableDuration,
    /// The interval to sync GC safepoint of changefeeds from TiCDC.
    pub sync_safepoint_interval: ReadableDuration,
    pub sync_ticdc_timeout: ReadableDuration,
}

impl Default for SafepointConfig {
    fn default() -> Self {
        Self {
            gc_ttl: ReadableDuration::hours(24),
            create_changefeed_gc_ttl: ReadableDuration::minutes(10),
            sync_safepoint_interval: ReadableDuration::minutes(1),
            sync_ticdc_timeout: ReadableDuration::secs(30),
        }
    }
}

#[derive(Serialize, Deserialize, Clone, Debug, Default)]
pub struct KeyspaceStates {
    pub(crate) feeds: HashMap<String, String>,
    pub(crate) pd_url: String,
    pub(crate) cdc_addr: String,

    // used in k8s.
    pub(crate) pd_sts_name: String,
    pub(crate) cdc_sts_name: String,
}

impl KeyspaceStates {
    #[cfg(feature = "testexport")]
    pub fn new_provisioned(pd_url: String, cdc_addr: String) -> Self {
        let mut states = Self::default();
        states.pd_url = pd_url;
        states.cdc_addr = cdc_addr;
        states
    }

    pub(crate) fn marshal(&self) -> Bytes {
        serde_json::to_vec(self).unwrap().into()
    }

    pub(crate) fn is_provisioned(&self) -> bool {
        self.pd_sts_name.is_empty()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum OwnershipLeaseMode {
    StaticInProcess,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct KeyspaceOwnership {
    pub(crate) keyspace_id: u32,
    pub(crate) owner_store_id: u64,
    pub(crate) owner_epoch: u64,
    pub(crate) lease_mode: OwnershipLeaseMode,
}

impl KeyspaceOwnership {
    pub(crate) fn new_local(keyspace_id: u32, owner_store_id: u64) -> Self {
        Self {
            keyspace_id,
            owner_store_id,
            owner_epoch: 0,
            lease_mode: OwnershipLeaseMode::StaticInProcess,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct OwnerShardDiscovery {
    pub(crate) advertise_addr: String,
    pub(crate) grpc_addr: String,
}

impl OwnerShardDiscovery {
    pub(crate) fn new_local(config: &ReplicationWorkerConfig) -> Self {
        Self {
            advertise_addr: config.advertise_addr.clone(),
            grpc_addr: config.grpc_addr.clone(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct KeyspacePlacement {
    pub(crate) ownership: KeyspaceOwnership,
    pub(crate) discovery: OwnerShardDiscovery,
}

impl KeyspacePlacement {
    pub(crate) fn new_local(keyspace_id: u32, config: &ReplicationWorkerConfig) -> Self {
        Self {
            ownership: KeyspaceOwnership::new_local(
                keyspace_id,
                config.merged_engine.merged_store_id,
            ),
            discovery: OwnerShardDiscovery::new_local(config),
        }
    }

    pub(crate) fn is_owned_by_store(&self, store_id: u64) -> bool {
        self.ownership.owner_store_id == store_id
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct OwnedKeyspaceReporting {
    placement: KeyspacePlacement,
}

impl OwnedKeyspaceReporting {
    pub(crate) fn new(placement: KeyspacePlacement) -> Self {
        Self { placement }
    }

    pub(crate) fn placement(&self) -> &KeyspacePlacement {
        &self.placement
    }

    pub(crate) fn keyspace_id(&self) -> u32 {
        self.placement.ownership.keyspace_id
    }
}

#[derive(Clone, Debug, Default)]
pub(crate) struct KeyspacePlacementState {
    placements: HashMap<u32, KeyspacePlacement>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum IngestDispatchRoute {
    LocalOwner,
    RemoteOwner,
    Unassigned,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct IngestDispatchKeyspace {
    pub(crate) keyspace_id: u32,
    pub(crate) owner_store_id: Option<u64>,
    pub(crate) owner_epoch: Option<u64>,
    pub(crate) region_ids: Vec<u64>,
    pub(crate) route: IngestDispatchRoute,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct IngestDispatchPlan {
    pub(crate) keyspaces: Vec<IngestDispatchKeyspace>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct IngestDispatchRemoteOwnerGroup {
    pub(crate) owner_store_id: u64,
    pub(crate) owner_epoch: Option<u64>,
    pub(crate) keyspace_ids: Vec<u32>,
    pub(crate) region_ids: Vec<u64>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct IngestDispatchBlockers {
    pub(crate) remote_owner_keyspaces: usize,
    pub(crate) remote_owner_regions: usize,
    pub(crate) unassigned_keyspaces: usize,
    pub(crate) unassigned_regions: usize,
}

impl IngestDispatchBlockers {
    pub(crate) fn is_empty(&self) -> bool {
        self.remote_owner_keyspaces == 0 && self.unassigned_keyspaces == 0
    }

    pub(crate) fn region_count(&self) -> usize {
        self.remote_owner_regions + self.unassigned_regions
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum IngestDispatchMode {
    Empty,
    LocalOnly,
    BlockedOnly,
    Mixed,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct IngestDispatchModeCounts {
    pub(crate) empty_batches: usize,
    pub(crate) local_only_batches: usize,
    pub(crate) blocked_only_batches: usize,
    pub(crate) mixed_batches: usize,
}

impl IngestDispatchModeCounts {
    pub(crate) fn record(&mut self, mode: IngestDispatchMode) {
        match mode {
            IngestDispatchMode::Empty => self.empty_batches += 1,
            IngestDispatchMode::LocalOnly => self.local_only_batches += 1,
            IngestDispatchMode::BlockedOnly => self.blocked_only_batches += 1,
            IngestDispatchMode::Mixed => self.mixed_batches += 1,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct IngestDispatchState {
    pub(crate) local_owner_keyspaces: usize,
    pub(crate) local_owner_regions: usize,
    pub(crate) blockers: IngestDispatchBlockers,
}

impl IngestDispatchState {
    pub(crate) fn from_plan(plan: &IngestDispatchPlan) -> Self {
        Self {
            local_owner_keyspaces: plan.keyspace_count(IngestDispatchRoute::LocalOwner),
            local_owner_regions: plan.region_count(IngestDispatchRoute::LocalOwner),
            blockers: plan.blockers(),
        }
    }

    pub(crate) fn mode(&self) -> IngestDispatchMode {
        match (self.local_owner_keyspaces > 0, self.blockers.is_empty()) {
            (false, true) => IngestDispatchMode::Empty,
            (true, true) => IngestDispatchMode::LocalOnly,
            (false, false) => IngestDispatchMode::BlockedOnly,
            (true, false) => IngestDispatchMode::Mixed,
        }
    }

    pub(crate) fn defers_fetch_advance(&self) -> bool {
        !self.blockers.is_empty()
    }

    pub(crate) fn blocks_local_apply(&self) -> bool {
        !self.blockers.is_empty()
    }

    pub(crate) fn merge(&mut self, other: IngestDispatchState) {
        self.local_owner_keyspaces += other.local_owner_keyspaces;
        self.local_owner_regions += other.local_owner_regions;
        self.blockers.remote_owner_keyspaces += other.blockers.remote_owner_keyspaces;
        self.blockers.remote_owner_regions += other.blockers.remote_owner_regions;
        self.blockers.unassigned_keyspaces += other.blockers.unassigned_keyspaces;
        self.blockers.unassigned_regions += other.blockers.unassigned_regions;
    }
}

impl IngestDispatchPlan {
    fn record_keyspace(&mut self, keyspace: IngestDispatchKeyspace) {
        if let Some(existing) = self
            .keyspaces
            .iter_mut()
            .find(|entry| entry.keyspace_id == keyspace.keyspace_id)
        {
            debug_assert_eq!(existing.route, keyspace.route);
            debug_assert_eq!(existing.owner_store_id, keyspace.owner_store_id);
            debug_assert_eq!(existing.owner_epoch, keyspace.owner_epoch);
            for region_id in keyspace.region_ids {
                if !existing.region_ids.contains(&region_id) {
                    existing.region_ids.push(region_id);
                }
            }
            return;
        }
        self.keyspaces.push(keyspace);
    }

    #[cfg(test)]
    pub(crate) fn merge(&mut self, other: IngestDispatchPlan) {
        for keyspace in other.keyspaces {
            self.record_keyspace(keyspace);
        }
    }

    pub(crate) fn keyspace_count(&self, route: IngestDispatchRoute) -> usize {
        self.keyspaces
            .iter()
            .filter(|entry| entry.route == route)
            .count()
    }

    pub(crate) fn region_count(&self, route: IngestDispatchRoute) -> usize {
        self.keyspaces
            .iter()
            .filter(|entry| entry.route == route)
            .map(|entry| entry.region_ids.len())
            .sum()
    }

    pub(crate) fn blocked_keyspaces(&self) -> impl Iterator<Item = &IngestDispatchKeyspace> + '_ {
        self.keyspaces.iter().filter(|entry| {
            matches!(
                entry.route,
                IngestDispatchRoute::RemoteOwner | IngestDispatchRoute::Unassigned
            )
        })
    }

    pub(crate) fn blockers(&self) -> IngestDispatchBlockers {
        let mut blockers = IngestDispatchBlockers::default();
        for keyspace in self.blocked_keyspaces() {
            match keyspace.route {
                IngestDispatchRoute::LocalOwner => {}
                IngestDispatchRoute::RemoteOwner => {
                    blockers.remote_owner_keyspaces += 1;
                    blockers.remote_owner_regions += keyspace.region_ids.len();
                }
                IngestDispatchRoute::Unassigned => {
                    blockers.unassigned_keyspaces += 1;
                    blockers.unassigned_regions += keyspace.region_ids.len();
                }
            }
        }
        blockers
    }

    pub(crate) fn remote_owner_groups(&self) -> Vec<IngestDispatchRemoteOwnerGroup> {
        let mut groups: Vec<IngestDispatchRemoteOwnerGroup> = Vec::new();
        for keyspace in self
            .keyspaces
            .iter()
            .filter(|entry| entry.route == IngestDispatchRoute::RemoteOwner)
        {
            let Some(owner_store_id) = keyspace.owner_store_id else {
                continue;
            };
            if let Some(group) = groups.iter_mut().find(|group| {
                group.owner_store_id == owner_store_id && group.owner_epoch == keyspace.owner_epoch
            }) {
                if !group.keyspace_ids.contains(&keyspace.keyspace_id) {
                    group.keyspace_ids.push(keyspace.keyspace_id);
                }
                for region_id in &keyspace.region_ids {
                    if !group.region_ids.contains(region_id) {
                        group.region_ids.push(*region_id);
                    }
                }
                continue;
            }
            groups.push(IngestDispatchRemoteOwnerGroup {
                owner_store_id,
                owner_epoch: keyspace.owner_epoch,
                keyspace_ids: vec![keyspace.keyspace_id],
                region_ids: keyspace.region_ids.clone(),
            });
        }
        groups
    }

    pub(crate) fn dispatch_state(&self) -> IngestDispatchState {
        IngestDispatchState::from_plan(self)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PlacementApplyResult {
    Inserted,
    Unchanged,
    Replaced,
    RejectedStale,
    RejectedConflict,
}

impl KeyspacePlacementState {
    pub(crate) fn get(&self, keyspace_id: u32) -> Option<&KeyspacePlacement> {
        self.placements.get(&keyspace_id)
    }

    pub(crate) fn snapshot(&self, keyspace_id: u32) -> Option<KeyspacePlacement> {
        self.get(keyspace_id).cloned()
    }

    #[cfg(test)]
    pub(crate) fn contains_keyspace(&self, keyspace_id: u32) -> bool {
        self.placements.contains_key(&keyspace_id)
    }

    pub(crate) fn apply(&mut self, placement: KeyspacePlacement) -> PlacementApplyResult {
        match self.placements.entry(placement.ownership.keyspace_id) {
            Entry::Vacant(entry) => {
                entry.insert(placement);
                PlacementApplyResult::Inserted
            }
            Entry::Occupied(mut entry) => {
                let current = entry.get();
                if current == &placement {
                    return PlacementApplyResult::Unchanged;
                }
                if placement.ownership.owner_epoch < current.ownership.owner_epoch {
                    return PlacementApplyResult::RejectedStale;
                }
                if placement.ownership.owner_epoch == current.ownership.owner_epoch {
                    return PlacementApplyResult::RejectedConflict;
                }
                entry.insert(placement);
                PlacementApplyResult::Replaced
            }
        }
    }

    pub(crate) fn record_local(
        &mut self,
        keyspace_id: u32,
        config: &ReplicationWorkerConfig,
    ) -> PlacementApplyResult {
        self.apply(KeyspacePlacement::new_local(keyspace_id, config))
    }

    pub(crate) fn remove(&mut self, keyspace_id: u32) -> Option<KeyspacePlacement> {
        self.placements.remove(&keyspace_id)
    }

    pub(crate) fn owner_reporting(
        &self,
        keyspace_id: u32,
        local_store_id: u64,
    ) -> Option<OwnedKeyspaceReporting> {
        let placement = self.snapshot(keyspace_id)?;
        placement
            .is_owned_by_store(local_store_id)
            .then_some(OwnedKeyspaceReporting::new(placement))
    }

    pub(crate) fn plan_ingest_dispatch(
        &self,
        summary: &SharedIngestApplySummary,
        local_store_id: u64,
    ) -> IngestDispatchPlan {
        let mut plan = IngestDispatchPlan::default();
        for keyspace_summary in &summary.keyspace_regions {
            let keyspace = match self.snapshot(keyspace_summary.keyspace_id) {
                Some(placement) if placement.is_owned_by_store(local_store_id) => {
                    IngestDispatchKeyspace {
                        keyspace_id: keyspace_summary.keyspace_id,
                        owner_store_id: Some(placement.ownership.owner_store_id),
                        owner_epoch: Some(placement.ownership.owner_epoch),
                        region_ids: keyspace_summary.region_ids.clone(),
                        route: IngestDispatchRoute::LocalOwner,
                    }
                }
                Some(placement) => IngestDispatchKeyspace {
                    keyspace_id: keyspace_summary.keyspace_id,
                    owner_store_id: Some(placement.ownership.owner_store_id),
                    owner_epoch: Some(placement.ownership.owner_epoch),
                    region_ids: keyspace_summary.region_ids.clone(),
                    route: IngestDispatchRoute::RemoteOwner,
                },
                None => IngestDispatchKeyspace {
                    keyspace_id: keyspace_summary.keyspace_id,
                    owner_store_id: None,
                    owner_epoch: None,
                    region_ids: keyspace_summary.region_ids.clone(),
                    route: IngestDispatchRoute::Unassigned,
                },
            };
            plan.record_keyspace(keyspace);
        }
        plan
    }
}

#[cfg(test)]
#[derive(Clone, Debug, Default)]
pub(crate) struct PlacementControllerState {
    desired: KeyspacePlacementState,
}

#[cfg(test)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum PlacementPropagationKind {
    Noop,
    Bootstrap,
    Refresh,
    Handoff,
}

#[cfg(test)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum PlacementPropagationStep {
    PrepareNewOwner {
        keyspace_id: u32,
        owner_store_id: u64,
        owner_epoch: u64,
    },
    FreezeOldOwner {
        keyspace_id: u32,
        owner_store_id: u64,
        owner_epoch: u64,
    },
    CommitDesiredPlacement {
        keyspace_id: u32,
        owner_store_id: u64,
        owner_epoch: u64,
    },
    ActivateNewOwner {
        keyspace_id: u32,
        owner_store_id: u64,
        owner_epoch: u64,
    },
    RefreshOwnerDiscovery {
        keyspace_id: u32,
        owner_store_id: u64,
        owner_epoch: u64,
    },
}

#[cfg(test)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PlacementPropagationPlan {
    pub(crate) apply_result: PlacementApplyResult,
    pub(crate) kind: PlacementPropagationKind,
    pub(crate) previous: Option<KeyspacePlacement>,
    pub(crate) next: KeyspacePlacement,
    pub(crate) steps: Vec<PlacementPropagationStep>,
}

#[cfg(test)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum DiscoveryPlaneHandoffStep {
    StartHeartbeats {
        keyspace_id: u32,
        owner_store_id: u64,
        owner_epoch: u64,
    },
    StopHeartbeats {
        keyspace_id: u32,
        owner_store_id: u64,
        owner_epoch: u64,
    },
    RefreshHeartbeats {
        keyspace_id: u32,
        owner_store_id: u64,
        owner_epoch: u64,
    },
}

#[cfg(test)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct DiscoveryPlaneHandoffPlan {
    pub(crate) keyspace_id: u32,
    pub(crate) previous_owner_store_id: Option<u64>,
    pub(crate) next_owner_store_id: Option<u64>,
    pub(crate) steps: Vec<DiscoveryPlaneHandoffStep>,
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CdcReRegistrationExpectation {
    KeepCurrentStream,
    RediscoverThroughPd,
}

#[cfg(test)]
impl DiscoveryPlaneHandoffPlan {
    pub(crate) fn max_concurrent_heartbeat_owners(&self) -> usize {
        let mut active_owners = std::collections::BTreeSet::new();
        if let Some(previous_owner_store_id) = self.previous_owner_store_id {
            active_owners.insert(previous_owner_store_id);
        }
        let mut max_owners = active_owners.len();
        for step in &self.steps {
            match step {
                DiscoveryPlaneHandoffStep::StartHeartbeats { owner_store_id, .. } => {
                    active_owners.insert(*owner_store_id);
                }
                DiscoveryPlaneHandoffStep::StopHeartbeats { owner_store_id, .. } => {
                    active_owners.remove(owner_store_id);
                }
                DiscoveryPlaneHandoffStep::RefreshHeartbeats { owner_store_id, .. } => {
                    active_owners.insert(*owner_store_id);
                }
            }
            max_owners = max_owners.max(active_owners.len());
        }
        max_owners
    }
}

#[cfg(test)]
impl PlacementPropagationPlan {
    pub(crate) fn discovery_plane_handoff_plan(&self) -> DiscoveryPlaneHandoffPlan {
        let keyspace_id = self.next.ownership.keyspace_id;
        let previous_owner_store_id = self.previous.as_ref().map(|p| p.ownership.owner_store_id);
        let next_owner_store_id = Some(self.next.ownership.owner_store_id);
        let mut steps = vec![];
        match self.kind {
            PlacementPropagationKind::Noop => {}
            PlacementPropagationKind::Bootstrap => {
                steps.push(DiscoveryPlaneHandoffStep::StartHeartbeats {
                    keyspace_id,
                    owner_store_id: self.next.ownership.owner_store_id,
                    owner_epoch: self.next.ownership.owner_epoch,
                });
            }
            PlacementPropagationKind::Refresh => {
                steps.push(DiscoveryPlaneHandoffStep::RefreshHeartbeats {
                    keyspace_id,
                    owner_store_id: self.next.ownership.owner_store_id,
                    owner_epoch: self.next.ownership.owner_epoch,
                });
            }
            PlacementPropagationKind::Handoff => {
                if let Some(previous) = &self.previous {
                    steps.push(DiscoveryPlaneHandoffStep::StopHeartbeats {
                        keyspace_id: previous.ownership.keyspace_id,
                        owner_store_id: previous.ownership.owner_store_id,
                        owner_epoch: previous.ownership.owner_epoch,
                    });
                }
                steps.push(DiscoveryPlaneHandoffStep::StartHeartbeats {
                    keyspace_id,
                    owner_store_id: self.next.ownership.owner_store_id,
                    owner_epoch: self.next.ownership.owner_epoch,
                });
            }
        }
        DiscoveryPlaneHandoffPlan {
            keyspace_id,
            previous_owner_store_id,
            next_owner_store_id,
            steps,
        }
    }

    pub(crate) fn cdc_re_registration_expectation(&self) -> CdcReRegistrationExpectation {
        match self.kind {
            PlacementPropagationKind::Noop | PlacementPropagationKind::Refresh => {
                CdcReRegistrationExpectation::KeepCurrentStream
            }
            PlacementPropagationKind::Bootstrap | PlacementPropagationKind::Handoff => {
                CdcReRegistrationExpectation::RediscoverThroughPd
            }
        }
    }
}

#[cfg(test)]
impl PlacementControllerState {
    pub(crate) fn desired_placement(&self, keyspace_id: u32) -> Option<&KeyspacePlacement> {
        self.desired.get(keyspace_id)
    }

    pub(crate) fn desired_snapshot(&self, keyspace_id: u32) -> Option<KeyspacePlacement> {
        self.desired.snapshot(keyspace_id)
    }

    pub(crate) fn apply_desired(&mut self, placement: KeyspacePlacement) -> PlacementApplyResult {
        self.apply_desired_with_plan(placement).apply_result
    }

    pub(crate) fn apply_desired_with_plan(
        &mut self,
        placement: KeyspacePlacement,
    ) -> PlacementPropagationPlan {
        let previous = self.desired.snapshot(placement.ownership.keyspace_id);
        let apply_result = self.desired.apply(placement.clone());
        let (kind, steps) = Self::build_propagation_steps(&previous, &placement, apply_result);
        PlacementPropagationPlan {
            apply_result,
            kind,
            previous,
            next: placement,
            steps,
        }
    }

    fn build_propagation_steps(
        previous: &Option<KeyspacePlacement>,
        next: &KeyspacePlacement,
        apply_result: PlacementApplyResult,
    ) -> (PlacementPropagationKind, Vec<PlacementPropagationStep>) {
        match apply_result {
            PlacementApplyResult::Unchanged => (PlacementPropagationKind::Noop, vec![]),
            PlacementApplyResult::RejectedStale | PlacementApplyResult::RejectedConflict => {
                (PlacementPropagationKind::Noop, vec![])
            }
            PlacementApplyResult::Inserted => (
                PlacementPropagationKind::Bootstrap,
                vec![
                    PlacementPropagationStep::CommitDesiredPlacement {
                        keyspace_id: next.ownership.keyspace_id,
                        owner_store_id: next.ownership.owner_store_id,
                        owner_epoch: next.ownership.owner_epoch,
                    },
                    PlacementPropagationStep::ActivateNewOwner {
                        keyspace_id: next.ownership.keyspace_id,
                        owner_store_id: next.ownership.owner_store_id,
                        owner_epoch: next.ownership.owner_epoch,
                    },
                    PlacementPropagationStep::RefreshOwnerDiscovery {
                        keyspace_id: next.ownership.keyspace_id,
                        owner_store_id: next.ownership.owner_store_id,
                        owner_epoch: next.ownership.owner_epoch,
                    },
                ],
            ),
            PlacementApplyResult::Replaced => {
                let Some(previous) = previous else {
                    return (PlacementPropagationKind::Noop, vec![]);
                };
                if previous.ownership.owner_store_id == next.ownership.owner_store_id {
                    (
                        PlacementPropagationKind::Refresh,
                        vec![
                            PlacementPropagationStep::CommitDesiredPlacement {
                                keyspace_id: next.ownership.keyspace_id,
                                owner_store_id: next.ownership.owner_store_id,
                                owner_epoch: next.ownership.owner_epoch,
                            },
                            PlacementPropagationStep::RefreshOwnerDiscovery {
                                keyspace_id: next.ownership.keyspace_id,
                                owner_store_id: next.ownership.owner_store_id,
                                owner_epoch: next.ownership.owner_epoch,
                            },
                        ],
                    )
                } else {
                    (
                        PlacementPropagationKind::Handoff,
                        vec![
                            PlacementPropagationStep::PrepareNewOwner {
                                keyspace_id: next.ownership.keyspace_id,
                                owner_store_id: next.ownership.owner_store_id,
                                owner_epoch: next.ownership.owner_epoch,
                            },
                            PlacementPropagationStep::FreezeOldOwner {
                                keyspace_id: previous.ownership.keyspace_id,
                                owner_store_id: previous.ownership.owner_store_id,
                                owner_epoch: previous.ownership.owner_epoch,
                            },
                            PlacementPropagationStep::CommitDesiredPlacement {
                                keyspace_id: next.ownership.keyspace_id,
                                owner_store_id: next.ownership.owner_store_id,
                                owner_epoch: next.ownership.owner_epoch,
                            },
                            PlacementPropagationStep::ActivateNewOwner {
                                keyspace_id: next.ownership.keyspace_id,
                                owner_store_id: next.ownership.owner_store_id,
                                owner_epoch: next.ownership.owner_epoch,
                            },
                            PlacementPropagationStep::RefreshOwnerDiscovery {
                                keyspace_id: next.ownership.keyspace_id,
                                owner_store_id: next.ownership.owner_store_id,
                                owner_epoch: next.ownership.owner_epoch,
                            },
                        ],
                    )
                }
            }
        }
    }

    pub(crate) fn plan_desired_change(
        &self,
        placement: KeyspacePlacement,
    ) -> PlacementPropagationPlan {
        let previous = self.desired.snapshot(placement.ownership.keyspace_id);
        let apply_result = match &previous {
            None => PlacementApplyResult::Inserted,
            Some(current) if current == &placement => PlacementApplyResult::Unchanged,
            Some(current) if placement.ownership.owner_epoch < current.ownership.owner_epoch => {
                PlacementApplyResult::RejectedStale
            }
            Some(current) if placement.ownership.owner_epoch == current.ownership.owner_epoch => {
                PlacementApplyResult::RejectedConflict
            }
            Some(_) => PlacementApplyResult::Replaced,
        };
        let (kind, steps) = Self::build_propagation_steps(&previous, &placement, apply_result);
        PlacementPropagationPlan {
            apply_result,
            kind,
            previous,
            next: placement,
            steps,
        }
    }

    pub(crate) fn plan_handoff(
        &self,
        placement: KeyspacePlacement,
    ) -> Option<PlacementPropagationPlan> {
        let plan = self.plan_desired_change(placement);
        (plan.kind == PlacementPropagationKind::Handoff).then_some(plan)
    }

    pub(crate) fn owned_keyspaces_for_store(&self, store_id: u64) -> Vec<u32> {
        let mut keyspace_ids: Vec<_> = self
            .desired
            .placements
            .values()
            .filter(|placement| placement.is_owned_by_store(store_id))
            .map(|placement| placement.ownership.keyspace_id)
            .collect();
        keyspace_ids.sort_unstable();
        keyspace_ids
    }
}

#[async_trait]
pub trait KeyspaceService: Send {
    fn keyspace_id(&self) -> u32;

    async fn start(&mut self) -> Result<()>;

    async fn destroy(&mut self) -> Result<()>;

    fn get_states(&self) -> &KeyspaceStates;

    fn get_states_mut(&mut self) -> &mut KeyspaceStates;

    fn get_pd_client(&self) -> Arc<dyn PdClient>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PinnedLoadTrigger {
    /// Triggered by merged_engine region create/update events.
    RegionChange,
    /// Triggered by `kv_get` when a pinned shard is missing.
    KvGet,
    /// Triggered by `kv_scan` when a pinned shard is missing.
    KvScan,
}

pub enum CdcMsg {
    AddKeyspace {
        keyspace_id: u32,
        pd_url: String,
        cdc_addr: String,
        cb: Box<dyn FnOnce(Result<()>) + Send>,
    },
    LoadKeyspaceShards {
        keyspace_id: u32,
        task_service: Box<dyn KeyspaceService>,
        cb: Box<dyn FnOnce(Result<()>) + Send>,
    },
    LoadKeyspaceShardMetas {
        keyspace_id: u32,
        cb: Box<dyn FnOnce(Result<KeyspaceShardMetas>) + Send>,
    },
    LoadRegionShardMeta {
        region_id: u64,
        cb: Box<dyn FnOnce(Result<ShardMeta>) + Send>,
    },
    LoadRegionShard {
        region_id: u64,
        attempt_token: u64,
        prepare_res: Result<()>,
        permit: Option<tokio::sync::OwnedSemaphorePermit>,
        compact_guard: Option<kvengine::table::tiny_meta::CompactPauseGuard>,
    },
    NewTask {
        keyspace_id: u32,
        changefeed_id: String,
        start_ts: u64,
        body: Bytes,
        cb: Box<dyn FnOnce(Result<(StatusCode, Bytes)>) + Send>,
    },
    OpenConn(cdc::Conn),
    Register {
        request: ChangeDataRequest,
        conn_id: ConnId,
    },
    SpawnRegisterHandler {
        request: ChangeDataRequest,
        conn_id: ConnId,
        snap_access: SnapAccess,
    },
    ResumeRegister {
        conn_id: ConnId,
        request_id: RequestId,
        snap_access: SnapAccess,
        init_id: InitId,
    },
    RegisterResult {
        region_id: u64,
        conn_id: ConnId,
        request_id: RequestId,
        init_id: InitId,
        err_opt: Option<cdc::Error>,
    },
    SpawnScanLocks {
        snap_access: SnapAccess,
    },
    ScanLocksResult {
        region_id: u64,
        locks: Result<Vec<(Vec<u8>, TimeStamp)>>,
        snap_version: SnapVersion,
    },
    Applied {
        region_id: u64,
        region_events: RegionEvents,
    },
    AppliedAdmin {
        region_id: u64,
        region_version: u64,
        admin: AdminRequest,
    },
    /// Region is logically destroyed by a topology change in merged_engine.
    RegionDestroyed {
        region_id: u64,
        region_version: u64,
    },
    EnsurePinnedShardLoaded {
        region_id: u64,
        trigger: PinnedLoadTrigger,
    },
    Deregister(Deregister),
    RemoveTask {
        keyspace_id: u32,
        changefeed_id: String,
        cb: Box<dyn FnOnce(Result<()>) + Send>,
    },
    RemoveKeyspace {
        keyspace_id: u32,
        force: bool,
        cb: Box<dyn FnOnce(Result<()>) + Send>,
    },
    GetKeyspaces {
        cb: Box<dyn FnOnce(Vec<u32>) + Send>,
    },
    Stop,
}

pub enum Deregister {
    Conn(ConnId),
    Request {
        conn_id: ConnId,
        request_id: RequestId,
    },
    Region {
        conn_id: ConnId,
        request_id: RequestId,
        region_id: u64,
    },
}

#[derive(Clone)]
struct ReplicationService {
    kv: kvengine::Engine,
    raft: RfEngine,
    scheduler: tikv_util::mpsc::Sender<CdcMsg>,
    load_shards_mode: LoadShardsMode,
    memory_quota: Arc<MemoryQuota>,
    runtime: tokio::runtime::Handle,
    txn_client: Arc<TxnClient>,
    enable_resolve_lock: bool,
}

enum PinnedShardCheck<'a> {
    InnerKey(InnerKey<'a>),
    InnerRange {
        start_key: InnerKey<'a>,
        end_key: InnerKey<'a>,
    },
}

struct BoundedScanRange {
    outer_start_key: Bytes,
    outer_end_key: Bytes,
}

impl ReplicationService {
    pub fn new(
        kv: kvengine::Engine,
        raft: RfEngine,
        scheduler: tikv_util::mpsc::Sender<CdcMsg>,
        load_shards_mode: LoadShardsMode,
        runtime: tokio::runtime::Handle,
        pd_endpoints: Vec<String>,
        security_config: SecurityConfig,
        enable_resolve_lock: bool,
    ) -> Result<Self> {
        const DEFAULT_GRPC_MAX_DECODING_MESSAGE_SIZE: usize = 128 * 1024 * 1024; // 128MB

        let mut client_config = tikv_client::Config::default()
            .with_grpc_max_decoding_message_size(DEFAULT_GRPC_MAX_DECODING_MESSAGE_SIZE);
        if !security_config.ca_path.is_empty()
            || !security_config.cert_path.is_empty()
            || !security_config.key_path.is_empty()
        {
            let SecurityConfig {
                ca_path,
                cert_path,
                key_path,
                ..
            } = security_config;
            client_config = client_config.with_security(ca_path, cert_path, key_path);
        }
        let txn_client = box_try!(
            runtime.block_on(TxnClient::new_with_config_api_v2_no_prefix(
                pd_endpoints.clone(),
                client_config.clone(),
            ))
        );
        Ok(Self {
            kv,
            raft,
            scheduler,
            load_shards_mode,
            memory_quota: Arc::new(MemoryQuota::new(1024 * 1024 * 1024)),
            runtime,
            txn_client: Arc::new(txn_client),
            enable_resolve_lock,
        })
    }

    fn prepend_keyspace_prefix(shard: &Shard, req_key: &[u8]) -> Option<Bytes> {
        if req_key.is_empty() {
            None
        } else {
            let mut outer_req_key = ApiV2::get_keyspace_prefix_by_id(shard.keyspace_id);
            outer_req_key.extend_from_slice(req_key);
            Some(outer_req_key.into())
        }
    }

    fn get_region_inner_bounds(&self, region_id: u64) -> Option<(OwnedInnerKey, OwnedInnerKey)> {
        let region_state = rfstore::store::load_last_peer_state(&self.raft, region_id)?;
        if merged_engine::peer_is_skippable(&region_state) {
            return None;
        }
        crate::util::get_inner_bounds_from_region(region_state.get_region())
    }

    fn should_pin_inner_range_for_region(
        &self,
        pinned_policy: &dyn PinnedShardPolicy,
        region_id: u64,
        start_key: InnerKey<'_>,
        end_key: InnerKey<'_>,
    ) -> bool {
        let Some((region_inner_start, region_inner_end)) = self.get_region_inner_bounds(region_id)
        else {
            return false;
        };
        let region_inner_start = region_inner_start.as_ref();
        let region_inner_end = region_inner_end.as_ref();
        let (bounded_start_key, bounded_end_key) = crate::util::clamp_range_to_bounds(
            &start_key,
            &end_key,
            &region_inner_start,
            &region_inner_end,
        );
        pinned_policy.should_pin_inner_range(
            InnerKey::from_inner_buf(bounded_start_key),
            InnerKey::from_inner_buf(bounded_end_key),
        )
    }

    fn build_bounded_scan_range(
        shard: &Shard,
        start_key: &[u8],
        end_key: &[u8],
    ) -> BoundedScanRange {
        let shard_inner_start = shard.inner_start();
        let shard_inner_end = shard.inner_end();
        let (bounded_start_key, bounded_end_key) = crate::util::clamp_range_to_bounds(
            start_key,
            end_key,
            &shard_inner_start,
            &shard_inner_end,
        );
        let outer_start_key = Self::prepend_keyspace_prefix(shard, bounded_start_key)
            .unwrap_or_else(|| shard.outer_start.clone());
        let outer_end_key = Self::prepend_keyspace_prefix(shard, bounded_end_key)
            .unwrap_or_else(|| shard.outer_end.clone());
        BoundedScanRange {
            outer_start_key,
            outer_end_key,
        }
    }

    fn handle_lazy_load_shard_not_found(
        &self,
        region_id: u64,
        trigger: PinnedLoadTrigger,
        pin_check: PinnedShardCheck<'_>,
    ) -> Option<kvproto::errorpb::Error> {
        let should_ensure_pinned_shard = match (&self.load_shards_mode, pin_check) {
            (LoadShardsMode::Lazy { pinned_policy }, PinnedShardCheck::InnerKey(key)) => {
                pinned_policy.should_pin_inner_key(key)
            }
            (
                LoadShardsMode::Lazy { pinned_policy },
                PinnedShardCheck::InnerRange { start_key, end_key },
            ) => self.should_pin_inner_range_for_region(
                pinned_policy.as_ref(),
                region_id,
                start_key,
                end_key,
            ),
            (LoadShardsMode::EagerAll, _) => false,
        };
        if !should_ensure_pinned_shard {
            return None;
        }

        let _ = self
            .scheduler
            .send(CdcMsg::EnsurePinnedShardLoaded { region_id, trigger });

        let mut region_err = kvproto::errorpb::Error::default();
        region_err
            .mut_server_is_busy()
            .set_reason(format!("pinned shard not loaded: region {}", region_id));
        Some(region_err)
    }

    fn get_shard(
        kv: &kvengine::Engine,
        ctx: &kvproto::kvrpcpb::Context,
    ) -> std::result::Result<Arc<Shard>, kvproto::errorpb::Error> {
        let region_id = ctx.get_region_id();
        let shard = match kv.get_shard(region_id) {
            Some(shard) => shard,
            None => {
                let mut region_err = kvproto::errorpb::Error::default();
                region_err.mut_region_not_found().set_region_id(region_id);
                return Err(region_err);
            }
        };
        if shard.ver != ctx.get_region_epoch().get_version() {
            let mut region_err = kvproto::errorpb::Error::default();
            let mut epoch_not_match = EpochNotMatch::default();

            let mut current_region = metapb::Region::default();
            current_region.set_id(region_id);
            current_region.set_start_key(shard.inner_start().to_vec());
            current_region.set_end_key(shard.inner_end().to_vec());

            let mut peer = metapb::Peer::default();
            peer.set_id(region_id);
            peer.set_store_id(kv.get_engine_id());
            current_region.mut_peers().push(peer);

            let mut region_epoch = RegionEpoch::default();
            region_epoch.set_conf_ver(1);
            region_epoch.set_version(shard.ver);
            current_region.set_region_epoch(region_epoch);

            epoch_not_match.mut_current_regions().push(current_region);
            region_err.set_epoch_not_match(epoch_not_match);
            return Err(region_err);
        }
        Ok(shard)
    }

    fn get_shard_with_lazy_load(
        &self,
        rpc_ctx: &kvproto::kvrpcpb::Context,
        trigger: PinnedLoadTrigger,
        pin_check: PinnedShardCheck<'_>,
    ) -> std::result::Result<Arc<Shard>, kvproto::errorpb::Error> {
        match Self::get_shard(&self.kv, rpc_ctx) {
            Ok(shard) => Ok(shard),
            Err(region_err) if region_err.has_region_not_found() => {
                if let Some(err) = self.handle_lazy_load_shard_not_found(
                    rpc_ctx.get_region_id(),
                    trigger,
                    pin_check,
                ) {
                    return Err(err);
                }
                Err(region_err)
            }
            Err(region_err) => Err(region_err),
        }
    }

    async fn kv_scan_lock_impl(
        runtime: tokio::runtime::Handle,
        kv: kvengine::Engine,
        txn_client: Arc<TxnClient>,
        req: ScanLockRequest,
    ) -> Result<ScanLockResponse> {
        const SCAN_LOCKS_MAX_LIMIT: usize = 65536;

        let region_id = req.get_context().get_region_id();
        tikv_util::set_current_region(region_id);

        let mut resp = ScanLockResponse::default();
        let shard = match Self::get_shard(&kv, req.get_context()) {
            Ok(shard) => shard,
            Err(region_err) => {
                resp.set_region_error(region_err);
                return Ok(resp);
            }
        };
        let tag = shard.tag();
        let keyspace_id = shard.keyspace_id;
        let scan_range =
            Self::build_bounded_scan_range(&shard, req.get_start_key(), req.get_end_key());
        let max_version = req.max_version.into();
        let limit = (req.limit as usize).min(SCAN_LOCKS_MAX_LIMIT);

        let snap_access = shard.new_snap_access();
        let keyspace_prefix_len = ApiV2::get_keyspace_prefix_by_id(keyspace_id).len();

        let locks = match runtime
            .spawn_blocking(move || {
                tikv_util::init_task_local_sync(|| {
                    tikv_util::set_current_region(region_id);
                    Self::scan_locks(
                        snap_access,
                        keyspace_prefix_len,
                        scan_range.outer_start_key,
                        scan_range.outer_end_key,
                        max_version,
                        limit,
                    )
                })
            })
            .await
        {
            Ok(Ok(locks)) => locks,
            Ok(Err(err)) => return Err(box_err!(err)),
            Err(err) if err.is_panic() => std::panic::resume_unwind(err.into_panic()),
            Err(err) => return Err(box_err!(err)),
        };
        if locks.is_empty() {
            return Ok(ScanLockResponse::default());
        }
        let total_locks_count = locks.len();
        debug!("{} kv_scan_lock: resolving locks", tag;
            "count" => total_locks_count, "locks" => ?&locks[..locks.len().min(5)]);

        // Use a zero start_ts to avoid push `min_commit_ts`.
        let caller_start_ts = TxnTimestamp::from_version(0);
        let client_locks = locks.into_iter().map(convert_lock_info).collect::<Vec<_>>();
        let live_locks = box_try!(
            txn_client
                .resolve_locks(client_locks, caller_start_ts, OPTIMISTIC_BACKOFF)
                .await
        );

        let resolved_locks_count = total_locks_count.saturating_sub(live_locks.len());
        REP_RESOLVED_LOCKS.inc_by(resolved_locks_count as u64);

        if !live_locks.is_empty() {
            warn!("{} kv_scan_lock: still has live locks", tag;
                "live_locks" => live_locks.len(), "resolved_locks" => resolved_locks_count);
            debug!(
                "{} kv_scan_lock: live locks {:?}",
                tag,
                &live_locks[..live_locks.len().min(5)]
            );
            REP_LIVE_LOCKS.inc_by(live_locks.len() as u64);
        } else {
            info!("{} kv_scan_lock: locks resolved", tag; "resolved_locks" => resolved_locks_count);
        }
        Ok(ScanLockResponse::default())
    }

    fn scan_locks(
        snap_access: SnapAccess,
        keyspace_prefix_len: usize,
        outer_start_key: Bytes,
        outer_end_key: Bytes,
        max_version: TimeStamp,
        limit: usize,
    ) -> Result<Vec<kvproto::kvrpcpb::LockInfo>> {
        let mut lock_iter = snap_access.new_iterator(LOCK_CF, false, false, None, false);
        lock_iter.set_range(outer_start_key, outer_end_key);
        let mut locks = Vec::new();
        while lock_iter.valid() && locks.len() < limit {
            let key = lock_iter.key().to_vec();
            let inner_lock_key = &key[keyspace_prefix_len..];
            if is_index_key(inner_lock_key) {
                lock_iter.next();
                continue;
            }
            let lock = box_try!(Lock::parse(lock_iter.val()).map_err(|e| {
                debug_assert!(false, "failed to parse lock: {:?}", e);
                e
            }));
            // Only Put/Delete locks need to be resolved.
            if lock.ts <= max_version && matches!(lock.lock_type, LockType::Put | LockType::Delete)
            {
                locks.push(lock.into_lock_info(key));
            }
            lock_iter.next();
        }
        Ok(locks)
    }
}

impl ReplicationService {
    fn handle_event_feed(
        &mut self,
        ctx: RpcContext<'_>,
        stream: RequestStream<ChangeDataRequest>,
        mut sink: DuplexSink<ChangeDataEvent>,
        _event_feed_v2: bool,
    ) {
        const CDC_CHANNEL_CAPACITY: usize = 128;

        // TODO: parse header for event_feed_v2.

        let conn_id = ConnId::new();
        let (event_sink, mut event_drain) =
            cdc::channel(conn_id, CDC_CHANNEL_CAPACITY, self.memory_quota.clone());
        let peer = ctx.peer();
        let conn = Conn::new(conn_id, event_sink, peer);

        if let Err(status) = self.scheduler.send(CdcMsg::OpenConn(conn)).map_err(|e| {
            RpcStatus::with_message(RpcStatusCode::INVALID_ARGUMENT, format!("{:?}", e))
        }) {
            error!("cdc connection initiate failed"; "error" => ?status);
            ctx.spawn(
                sink.fail(status)
                    .unwrap_or_else(|e| error!("cdc failed to send error"; "error" => ?e)),
            );
            return;
        }

        let scheduler = self.scheduler.clone();
        let recv_req = stream.try_for_each(move |request| {
            info!("got event feed request {:?}", request);
            let ret = Self::handle_request(&scheduler, request, conn_id)
                .map_err(|rpc_status| grpcio::Error::RpcFailure(rpc_status));
            future::ready(ret)
        });

        let peer = ctx.peer();
        let scheduler = self.scheduler.clone();
        ctx.spawn(async move {
            let res = recv_req.await;
            // Unregister this downstream only.
            if let Err(e) = scheduler.send(CdcMsg::Deregister(Deregister::Conn(conn_id))) {
                error!("cdc deregister failed"; "error" => ?e, "conn" => ?conn_id);
            }
            match res {
                Ok(()) => {
                    info!("cdc receive closed"; "downstream" => peer, "conn" => ?conn_id);
                }
                Err(e) => {
                    warn!("cdc receive failed"; "error" => ?e, "downstream" => peer, "conn" => ?conn_id);
                }
            }
        });

        let peer = ctx.peer();
        let scheduler = self.scheduler.clone();

        ctx.spawn(async move {
            let res = event_drain.forward(&mut sink, None).await;
            // Unregister this downstream only.
            if let Err(e) = scheduler.send(CdcMsg::Deregister(Deregister::Conn(conn_id))) {
                error!("cdc deregister failed"; "error" => ?e, "conn" => ?conn_id);
            }
            match res {
                Ok(_s) => {
                    info!("cdc send closed"; "downstream" => peer, "conn" => ?conn_id);
                    let _ = sink.close().await;
                }
                Err(e) => {
                    warn!("cdc send failed"; "error" => ?e, "downstream" => peer, "conn" => ?conn_id);
                }
            }
        });
        info!("cdc event feed started"; "conn" => ?conn_id);
    }

    fn handle_request(
        scheduler: &tikv_util::mpsc::Sender<CdcMsg>,
        request: ChangeDataRequest,
        conn_id: ConnId,
    ) -> std::result::Result<(), RpcStatus> {
        match request.request {
            None | Some(cdcpb::ChangeDataRequest_oneof_request::Register(_)) => scheduler
                .send(CdcMsg::Register { request, conn_id })
                .map_err(|e| {
                    RpcStatus::with_message(
                        RpcStatusCode::RESOURCE_EXHAUSTED,
                        format!("replication worker is busy: {:?}", e),
                    )
                }),
            Some(cdcpb::ChangeDataRequest_oneof_request::Deregister(_)) => {
                let deregister = if request.region_id == 0 {
                    Deregister::Request {
                        conn_id,
                        request_id: request.request_id.into(),
                    }
                } else {
                    Deregister::Region {
                        conn_id,
                        request_id: request.request_id.into(),
                        region_id: request.region_id,
                    }
                };
                scheduler.send(CdcMsg::Deregister(deregister)).map_err(|e| {
                    RpcStatus::with_message(
                        RpcStatusCode::RESOURCE_EXHAUSTED,
                        format!("replication worker is busy: {:?}", e),
                    )
                })
            }
            _ => Err(RpcStatus::with_message(
                RpcStatusCode::INVALID_ARGUMENT,
                format!("request not supported: {:?}", request),
            )),
        }
    }
}

impl ChangeData for ReplicationService {
    fn event_feed(
        &mut self,
        ctx: RpcContext<'_>,
        stream: RequestStream<ChangeDataRequest>,
        sink: DuplexSink<ChangeDataEvent>,
    ) {
        self.handle_event_feed(ctx, stream, sink, false);
    }

    fn event_feed_v2(
        &mut self,
        ctx: RpcContext<'_>,
        stream: RequestStream<ChangeDataRequest>,
        sink: DuplexSink<ChangeDataEvent>,
    ) {
        self.handle_event_feed(ctx, stream, sink, true);
    }
}

impl Tikv for ReplicationService {
    fn kv_scan(&mut self, ctx: RpcContext<'_>, req: ScanRequest, sink: UnarySink<ScanResponse>) {
        if req.reverse {
            let status = RpcStatus::new(RpcStatusCode::INVALID_ARGUMENT);
            ctx.spawn(
                sink.fail(status.clone())
                    .unwrap_or_else(|e| error!("kv_scan failed"; "error" => ?e)),
            );
            return;
        }
        let mut resp = ScanResponse::default();
        let rpc_ctx = req.get_context();
        let region_id = rpc_ctx.get_region_id();
        let shard = match self.get_shard_with_lazy_load(
            rpc_ctx,
            PinnedLoadTrigger::KvScan,
            PinnedShardCheck::InnerRange {
                start_key: InnerKey::from_inner_buf(req.get_start_key()),
                end_key: InnerKey::from_inner_buf(req.get_end_key()),
            },
        ) {
            Ok(shard) => shard,
            Err(region_err) => {
                resp.set_region_error(region_err);
                ctx.spawn(
                    sink.success(resp)
                        .unwrap_or_else(|e| error!("kv_scan failed"; "error" => ?e)),
                );
                return;
            }
        };
        let scan_range =
            Self::build_bounded_scan_range(&shard, req.get_start_key(), req.get_end_key());
        let read_ts = Some(req.get_version());
        let snap_access = shard.new_snap_access();
        let task = async move {
            tikv_util::set_current_region(region_id);
            // TODO: handle locks.
            let mut iter = snap_access
                .new_iterator_async(WRITE_CF, false, false, read_ts, false)
                .await;
            iter.set_range_async(scan_range.outer_start_key, scan_range.outer_end_key)
                .await;
            let mut kv_pairs = vec![];
            let keyspace_prefix_len = ApiV2::get_keyspace_prefix_by_id(shard.keyspace_id).len();
            while iter.valid() {
                if kv_pairs.len() == req.get_limit() as usize {
                    break;
                }
                let mut kv_pair = kvproto::kvrpcpb::KvPair::default();
                let key = iter.key();
                // trim keyspace prefix.
                kv_pair.set_key(key[keyspace_prefix_len..].to_vec());
                let val = iter.val();
                if val.is_empty() {
                    iter.next_async().await;
                    continue;
                }
                kv_pair.set_value(val.to_vec());
                kv_pairs.push(kv_pair);
                iter.next_async().await;
            }
            resp.set_pairs(kv_pairs.into());
            resp
        };
        let resp = self.runtime.spawn(tikv_util::init_task_local(task));
        let fut = async move {
            match resp.await {
                Ok(resp) => sink.success(resp).await,
                Err(err) if err.is_panic() => {
                    panic!("kv_scan panic");
                }
                Err(err) => {
                    sink.fail(RpcStatus::with_message(
                        RpcStatusCode::CANCELLED,
                        format!("{}", err),
                    ))
                    .await
                }
            }
            .unwrap_or_else(|e| {
                error!("kv_scan rpc failed"; "error" => ?e);
            });
        };
        ctx.spawn(fut);
    }

    fn kv_get(&mut self, ctx: RpcContext<'_>, req: GetRequest, sink: UnarySink<GetResponse>) {
        let mut resp = GetResponse::default();
        let rpc_ctx = req.get_context();
        let region_id = rpc_ctx.get_region_id();
        let shard = match self.get_shard_with_lazy_load(
            rpc_ctx,
            PinnedLoadTrigger::KvGet,
            PinnedShardCheck::InnerKey(InnerKey::from_inner_buf(req.get_key())),
        ) {
            Ok(shard) => shard,
            Err(region_err) => {
                resp.set_region_error(region_err);
                ctx.spawn(
                    sink.success(resp)
                        .unwrap_or_else(|e| error!("kv_get failed"; "error" => ?e)),
                );
                return;
            }
        };
        let snap_access = shard.new_snap_access();
        let key = Self::prepend_keyspace_prefix(&shard, req.get_key()).unwrap();
        let task = async move {
            tikv_util::set_current_region(region_id);
            // TODO: handle locks.
            let item = snap_access
                .get_async(WRITE_CF, &key, req.get_version())
                .await;
            if !item.get_value().is_empty() {
                resp.set_value(item.get_value().to_vec());
            } else {
                resp.set_not_found(true);
            }
            resp
        };
        let resp = self.runtime.spawn(tikv_util::init_task_local(task));
        let fut = async move {
            match resp.await {
                Ok(resp) => sink.success(resp).await,
                Err(err) if err.is_panic() => {
                    panic!("kv_get panic");
                }
                Err(err) => {
                    sink.fail(RpcStatus::with_message(
                        RpcStatusCode::CANCELLED,
                        format!("{}", err),
                    ))
                    .await
                }
            }
            .unwrap_or_else(|e| {
                error!("kv_get rpc failed"; "error" => ?e);
            });
        };
        ctx.spawn(fut);
    }

    fn kv_scan_lock(
        &mut self,
        ctx: RpcContext<'_>,
        req: ScanLockRequest,
        sink: UnarySink<ScanLockResponse>,
    ) {
        let tag = ShardTag::from_pb_ctx(req.get_context());
        info!("{} kv_scan_lock", tag; "req" => ?req);
        if !self.enable_resolve_lock {
            let fut = async move {
                sink.success(ScanLockResponse::default())
                    .await
                    .unwrap_or_else(|e| {
                        error!("{} kv_scan_lock failed", tag; "error" => ?e);
                    });
            };
            ctx.spawn(fut);
            return;
        }
        let task = Self::kv_scan_lock_impl(
            self.runtime.clone(),
            self.kv.clone(),
            self.txn_client.clone(),
            req,
        );
        let resp = self.runtime.spawn(tikv_util::init_task_local(task));
        let fut = async move {
            match resp.await {
                Ok(Ok(resp)) => sink.success(resp).await,
                Ok(Err(err)) => {
                    error!("{} kv_scan_lock failed", tag; "error" => ?err);
                    let mut resp = ScanLockResponse::default();
                    let mut region_err = kvproto::errorpb::Error::default();
                    region_err.set_message(format!("{}", err));
                    resp.set_region_error(region_err);
                    sink.success(resp).await
                }
                Err(err) if err.is_panic() => {
                    panic!("kv_scan_lock panic");
                }
                Err(err) => {
                    sink.fail(RpcStatus::with_message(
                        RpcStatusCode::CANCELLED,
                        format!("{}", err),
                    ))
                    .await
                }
            }
            .unwrap_or_else(|e| {
                error!("{} kv_scan_lock failed", tag; "error" => ?e);
            });
        };
        ctx.spawn(fut);
    }
}

pub async fn bootstrap(
    pd_client: Arc<dyn PdClient>,
    store_id: u64,
    advertise_addr: String,
) -> Result<()> {
    let bootstrapped = pd_client.is_cluster_bootstrapped()?;
    if !bootstrapped {
        let mut store = metapb::Store::new();
        store.set_id(store_id);
        store.set_node_state(NodeState::Serving);
        store.set_address(advertise_addr);
        store.set_version(tikv_build_version().to_string());
        let mut initial_region = metapb::Region::new();
        initial_region.set_id(1);
        let mut initial_peer = metapb::Peer::new();
        initial_peer.set_id(1);
        initial_peer.set_store_id(store_id);
        initial_region.set_peers(vec![initial_peer].into());
        let mut initial_epoch = RegionEpoch::new();
        initial_epoch.set_version(1);
        initial_epoch.set_conf_ver(1);
        initial_region.set_region_epoch(initial_epoch);
        pd_client.bootstrap_cluster(store, initial_region)?;
    }
    Ok(())
}

fn convert_lock_info(mut lock: kvproto::kvrpcpb::LockInfo) -> TxnLockInfo {
    TxnLockInfo {
        primary_lock: lock.take_primary_lock(),
        lock_version: lock.get_lock_version(),
        key: lock.take_key(),
        lock_ttl: lock.get_lock_ttl(),
        txn_size: lock.get_txn_size(),
        lock_type: lock.get_lock_type() as i32,
        lock_for_update_ts: lock.get_lock_for_update_ts(),
        use_async_commit: lock.get_use_async_commit(),
        min_commit_ts: lock.get_min_commit_ts(),
        secondaries: lock.take_secondaries().into_iter().collect(),
        duration_to_last_update_ms: lock.get_duration_to_last_update_ms(),
        is_txn_file: lock.get_is_txn_file(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_keyspace_placement_local_snapshot_keeps_owner_and_discovery() {
        let mut config = ReplicationWorkerConfig::default();
        config.grpc_addr = "127.0.0.1:20176".to_string();
        config.advertise_addr = "replication-worker-0:20176".to_string();
        config.merged_engine.merged_store_id = 2048;

        let placement = KeyspacePlacement::new_local(416975, &config);

        assert_eq!(placement.ownership.keyspace_id, 416975);
        assert_eq!(placement.ownership.owner_store_id, 2048);
        assert_eq!(placement.ownership.owner_epoch, 0);
        assert_eq!(
            placement.ownership.lease_mode,
            OwnershipLeaseMode::StaticInProcess
        );
        assert_eq!(placement.discovery.grpc_addr, "127.0.0.1:20176");
        assert_eq!(
            placement.discovery.advertise_addr,
            "replication-worker-0:20176"
        );
    }

    #[test]
    fn test_keyspace_placement_state_tracks_local_placements() {
        let mut config = ReplicationWorkerConfig::default();
        config.grpc_addr = "127.0.0.1:20176".to_string();
        config.advertise_addr = "replication-worker-0:20176".to_string();
        config.merged_engine.merged_store_id = 2048;

        let mut placements = KeyspacePlacementState::default();
        assert_eq!(
            placements.record_local(7, &config),
            PlacementApplyResult::Inserted
        );
        assert_eq!(
            placements.record_local(9, &config),
            PlacementApplyResult::Inserted
        );
        let first = placements.snapshot(7).unwrap();
        let second = placements.snapshot(9).unwrap();

        assert_eq!(placements.snapshot(7), Some(first));
        assert_eq!(placements.snapshot(9), Some(second));
        assert!(placements.contains_keyspace(7));
        assert!(placements.remove(7).is_some());
        assert!(!placements.contains_keyspace(7));
        assert!(placements.snapshot(7).is_none());
    }

    #[test]
    fn test_keyspace_placement_state_creates_owner_reporting_snapshot() {
        let mut config = ReplicationWorkerConfig::default();
        config.grpc_addr = "127.0.0.1:20176".to_string();
        config.advertise_addr = "replication-worker-0:20176".to_string();
        config.merged_engine.merged_store_id = 2048;

        let mut placements = KeyspacePlacementState::default();
        assert_eq!(
            placements.record_local(11, &config),
            PlacementApplyResult::Inserted
        );
        let placement = placements.snapshot(11).unwrap();
        let reporting = placements.owner_reporting(11, 2048).unwrap();

        assert_eq!(reporting.keyspace_id(), 11);
        assert_eq!(reporting.placement(), &placement);
        assert!(placements.owner_reporting(11, 4096).is_none());
        assert!(placements.owner_reporting(12, 2048).is_none());
    }

    #[test]
    fn test_keyspace_placement_state_builds_owner_aware_ingest_dispatch_plan() {
        let mut config = ReplicationWorkerConfig::default();
        config.grpc_addr = "127.0.0.1:20176".to_string();
        config.advertise_addr = "replication-worker-0:20176".to_string();
        config.merged_engine.merged_store_id = 2048;

        let mut placements = KeyspacePlacementState::default();
        assert_eq!(
            placements.record_local(11, &config),
            PlacementApplyResult::Inserted
        );

        let mut remote = KeyspacePlacement::new_local(22, &config);
        remote.ownership.owner_store_id = 4096;
        remote.ownership.owner_epoch = 7;
        assert_eq!(placements.apply(remote), PlacementApplyResult::Inserted);

        let mut summary = SharedIngestApplySummary::default();
        summary.record(101, 11);
        summary.record(201, 22);
        summary.record(301, 33);

        let plan = placements.plan_ingest_dispatch(&summary, 2048);
        assert_eq!(
            plan.dispatch_state(),
            IngestDispatchState {
                local_owner_keyspaces: 1,
                local_owner_regions: 1,
                blockers: IngestDispatchBlockers {
                    remote_owner_keyspaces: 1,
                    remote_owner_regions: 1,
                    unassigned_keyspaces: 1,
                    unassigned_regions: 1,
                },
            }
        );
        assert_eq!(plan.dispatch_state().mode(), IngestDispatchMode::Mixed);
        assert_eq!(plan.keyspace_count(IngestDispatchRoute::LocalOwner), 1);
        assert_eq!(plan.keyspace_count(IngestDispatchRoute::RemoteOwner), 1);
        assert_eq!(plan.keyspace_count(IngestDispatchRoute::Unassigned), 1);
        assert_eq!(plan.region_count(IngestDispatchRoute::LocalOwner), 1);
        assert_eq!(plan.region_count(IngestDispatchRoute::RemoteOwner), 1);
        assert_eq!(plan.region_count(IngestDispatchRoute::Unassigned), 1);
        assert_eq!(
            plan.blockers(),
            IngestDispatchBlockers {
                remote_owner_keyspaces: 1,
                remote_owner_regions: 1,
                unassigned_keyspaces: 1,
                unassigned_regions: 1,
            }
        );
        assert!(plan.dispatch_state().defers_fetch_advance());
        assert!(plan.dispatch_state().blocks_local_apply());
        assert_eq!(
            plan.keyspaces,
            vec![
                IngestDispatchKeyspace {
                    keyspace_id: 11,
                    owner_store_id: Some(2048),
                    owner_epoch: Some(0),
                    region_ids: vec![101],
                    route: IngestDispatchRoute::LocalOwner,
                },
                IngestDispatchKeyspace {
                    keyspace_id: 22,
                    owner_store_id: Some(4096),
                    owner_epoch: Some(7),
                    region_ids: vec![201],
                    route: IngestDispatchRoute::RemoteOwner,
                },
                IngestDispatchKeyspace {
                    keyspace_id: 33,
                    owner_store_id: None,
                    owner_epoch: None,
                    region_ids: vec![301],
                    route: IngestDispatchRoute::Unassigned,
                },
            ]
        );

        let mut local_only_summary = SharedIngestApplySummary::default();
        local_only_summary.record(401, 11);
        let local_only_plan = placements.plan_ingest_dispatch(&local_only_summary, 2048);
        assert_eq!(
            local_only_plan.dispatch_state().mode(),
            IngestDispatchMode::LocalOnly
        );
        assert_eq!(
            local_only_plan.blockers(),
            IngestDispatchBlockers::default()
        );
        assert!(!local_only_plan.dispatch_state().defers_fetch_advance());
        assert!(!local_only_plan.dispatch_state().blocks_local_apply());

        let mut merged = local_only_plan.clone();
        merged.merge(plan.clone());
        assert_eq!(merged.keyspace_count(IngestDispatchRoute::LocalOwner), 1);
        assert_eq!(merged.keyspace_count(IngestDispatchRoute::RemoteOwner), 1);
        assert_eq!(merged.keyspace_count(IngestDispatchRoute::Unassigned), 1);
        assert_eq!(merged.region_count(IngestDispatchRoute::LocalOwner), 2);
    }

    #[test]
    fn test_ingest_dispatch_state_reports_explicit_modes() {
        let empty = IngestDispatchState::default();
        assert_eq!(empty.mode(), IngestDispatchMode::Empty);
        assert!(!empty.defers_fetch_advance());
        assert!(!empty.blocks_local_apply());

        let local_only = IngestDispatchState {
            local_owner_keyspaces: 1,
            local_owner_regions: 2,
            ..Default::default()
        };
        assert_eq!(local_only.mode(), IngestDispatchMode::LocalOnly);
        assert!(!local_only.defers_fetch_advance());

        let blocked_only = IngestDispatchState {
            blockers: IngestDispatchBlockers {
                remote_owner_keyspaces: 1,
                remote_owner_regions: 2,
                ..Default::default()
            },
            ..Default::default()
        };
        assert_eq!(blocked_only.mode(), IngestDispatchMode::BlockedOnly);
        assert!(blocked_only.blocks_local_apply());

        let mixed = IngestDispatchState {
            local_owner_keyspaces: 1,
            local_owner_regions: 1,
            blockers: IngestDispatchBlockers {
                remote_owner_keyspaces: 1,
                remote_owner_regions: 1,
                unassigned_keyspaces: 1,
                unassigned_regions: 1,
            },
        };
        assert_eq!(mixed.mode(), IngestDispatchMode::Mixed);
        assert!(mixed.defers_fetch_advance());
    }

    #[test]
    fn test_ingest_dispatch_mode_counts_records_modes() {
        let mut counts = IngestDispatchModeCounts::default();
        counts.record(IngestDispatchMode::Empty);
        counts.record(IngestDispatchMode::LocalOnly);
        counts.record(IngestDispatchMode::BlockedOnly);
        counts.record(IngestDispatchMode::Mixed);
        counts.record(IngestDispatchMode::Mixed);
        assert_eq!(
            counts,
            IngestDispatchModeCounts {
                empty_batches: 1,
                local_only_batches: 1,
                blocked_only_batches: 1,
                mixed_batches: 2,
            }
        );
    }

    #[test]
    fn test_ingest_dispatch_plan_groups_remote_owners() {
        let plan = IngestDispatchPlan {
            keyspaces: vec![
                IngestDispatchKeyspace {
                    keyspace_id: 11,
                    owner_store_id: Some(5001),
                    owner_epoch: Some(7),
                    region_ids: vec![101],
                    route: IngestDispatchRoute::RemoteOwner,
                },
                IngestDispatchKeyspace {
                    keyspace_id: 22,
                    owner_store_id: Some(5001),
                    owner_epoch: Some(7),
                    region_ids: vec![201, 202],
                    route: IngestDispatchRoute::RemoteOwner,
                },
                IngestDispatchKeyspace {
                    keyspace_id: 33,
                    owner_store_id: Some(6001),
                    owner_epoch: Some(9),
                    region_ids: vec![301],
                    route: IngestDispatchRoute::RemoteOwner,
                },
                IngestDispatchKeyspace {
                    keyspace_id: 44,
                    owner_store_id: Some(2048),
                    owner_epoch: Some(1),
                    region_ids: vec![401],
                    route: IngestDispatchRoute::LocalOwner,
                },
            ],
        };
        assert_eq!(
            plan.remote_owner_groups(),
            vec![
                IngestDispatchRemoteOwnerGroup {
                    owner_store_id: 5001,
                    owner_epoch: Some(7),
                    keyspace_ids: vec![11, 22],
                    region_ids: vec![101, 201, 202],
                },
                IngestDispatchRemoteOwnerGroup {
                    owner_store_id: 6001,
                    owner_epoch: Some(9),
                    keyspace_ids: vec![33],
                    region_ids: vec![301],
                },
            ]
        );
    }

    #[test]
    fn test_keyspace_placement_state_applies_epoch_rules() {
        let mut config = ReplicationWorkerConfig::default();
        config.grpc_addr = "127.0.0.1:20176".to_string();
        config.advertise_addr = "replication-worker-0:20176".to_string();
        config.merged_engine.merged_store_id = 2048;

        let mut placements = KeyspacePlacementState::default();
        let mut base = KeyspacePlacement::new_local(13, &config);
        base.ownership.owner_epoch = 3;
        assert_eq!(
            placements.apply(base.clone()),
            PlacementApplyResult::Inserted
        );
        assert_eq!(
            placements.apply(base.clone()),
            PlacementApplyResult::Unchanged
        );

        let mut stale = base.clone();
        stale.ownership.owner_epoch = 2;
        assert_eq!(placements.apply(stale), PlacementApplyResult::RejectedStale);

        let mut conflict = base.clone();
        conflict.discovery.grpc_addr = "127.0.0.1:30176".to_string();
        assert_eq!(
            placements.apply(conflict),
            PlacementApplyResult::RejectedConflict
        );

        let mut newer = base.clone();
        newer.ownership.owner_epoch = 4;
        newer.discovery.grpc_addr = "127.0.0.1:40176".to_string();
        assert_eq!(
            placements.apply(newer.clone()),
            PlacementApplyResult::Replaced
        );
        assert_eq!(placements.snapshot(13), Some(newer));
    }

    #[test]
    fn test_placement_controller_state_tracks_desired_owner_store() {
        let mut config = ReplicationWorkerConfig::default();
        config.grpc_addr = "127.0.0.1:20176".to_string();
        config.advertise_addr = "replication-worker-0:20176".to_string();
        config.merged_engine.merged_store_id = 2048;

        let mut controller = PlacementControllerState::default();
        assert_eq!(
            controller.apply_desired(KeyspacePlacement::new_local(7, &config)),
            PlacementApplyResult::Inserted
        );
        assert_eq!(
            controller.apply_desired(KeyspacePlacement::new_local(9, &config)),
            PlacementApplyResult::Inserted
        );

        let mut remote = KeyspacePlacement::new_local(11, &config);
        remote.ownership.owner_store_id = 4096;
        remote.ownership.owner_epoch = 1;
        remote.discovery.grpc_addr = "127.0.0.1:30176".to_string();
        remote.discovery.advertise_addr = "replication-worker-1:20176".to_string();
        assert_eq!(
            controller.apply_desired(remote.clone()),
            PlacementApplyResult::Inserted
        );

        assert_eq!(controller.owned_keyspaces_for_store(2048), vec![7, 9]);
        assert_eq!(controller.owned_keyspaces_for_store(4096), vec![11]);
        assert_eq!(controller.desired_snapshot(11), Some(remote));
        assert!(controller.desired_placement(99).is_none());
    }

    #[test]
    fn test_placement_controller_state_builds_bootstrap_refresh_and_handoff_plans() {
        let mut config = ReplicationWorkerConfig::default();
        config.grpc_addr = "127.0.0.1:20176".to_string();
        config.advertise_addr = "replication-worker-0:20176".to_string();
        config.merged_engine.merged_store_id = 2048;

        let mut controller = PlacementControllerState::default();
        let bootstrap =
            controller.apply_desired_with_plan(KeyspacePlacement::new_local(7, &config));
        assert_eq!(bootstrap.apply_result, PlacementApplyResult::Inserted);
        assert_eq!(bootstrap.kind, PlacementPropagationKind::Bootstrap);
        assert_eq!(
            bootstrap.steps,
            vec![
                PlacementPropagationStep::CommitDesiredPlacement {
                    keyspace_id: 7,
                    owner_store_id: 2048,
                    owner_epoch: 0,
                },
                PlacementPropagationStep::ActivateNewOwner {
                    keyspace_id: 7,
                    owner_store_id: 2048,
                    owner_epoch: 0,
                },
                PlacementPropagationStep::RefreshOwnerDiscovery {
                    keyspace_id: 7,
                    owner_store_id: 2048,
                    owner_epoch: 0,
                },
            ]
        );
        let bootstrap_discovery = bootstrap.discovery_plane_handoff_plan();
        assert_eq!(
            bootstrap_discovery.steps,
            vec![DiscoveryPlaneHandoffStep::StartHeartbeats {
                keyspace_id: 7,
                owner_store_id: 2048,
                owner_epoch: 0,
            }]
        );
        assert_eq!(bootstrap_discovery.max_concurrent_heartbeat_owners(), 1);
        assert_eq!(
            bootstrap.cdc_re_registration_expectation(),
            CdcReRegistrationExpectation::RediscoverThroughPd
        );

        let mut refresh = KeyspacePlacement::new_local(7, &config);
        refresh.ownership.owner_epoch = 1;
        let refresh = controller.apply_desired_with_plan(refresh);
        assert_eq!(refresh.apply_result, PlacementApplyResult::Replaced);
        assert_eq!(refresh.kind, PlacementPropagationKind::Refresh);
        assert_eq!(
            refresh.steps,
            vec![
                PlacementPropagationStep::CommitDesiredPlacement {
                    keyspace_id: 7,
                    owner_store_id: 2048,
                    owner_epoch: 1,
                },
                PlacementPropagationStep::RefreshOwnerDiscovery {
                    keyspace_id: 7,
                    owner_store_id: 2048,
                    owner_epoch: 1,
                },
            ]
        );
        let refresh_discovery = refresh.discovery_plane_handoff_plan();
        assert_eq!(
            refresh_discovery.steps,
            vec![DiscoveryPlaneHandoffStep::RefreshHeartbeats {
                keyspace_id: 7,
                owner_store_id: 2048,
                owner_epoch: 1,
            }]
        );
        assert_eq!(refresh_discovery.max_concurrent_heartbeat_owners(), 1);
        assert_eq!(
            refresh.cdc_re_registration_expectation(),
            CdcReRegistrationExpectation::KeepCurrentStream
        );

        let mut handoff = KeyspacePlacement::new_local(7, &config);
        handoff.ownership.owner_store_id = 4096;
        handoff.ownership.owner_epoch = 2;
        handoff.discovery.grpc_addr = "127.0.0.1:30176".to_string();
        handoff.discovery.advertise_addr = "replication-worker-1:20176".to_string();
        let handoff = controller.apply_desired_with_plan(handoff);
        assert_eq!(handoff.apply_result, PlacementApplyResult::Replaced);
        assert_eq!(handoff.kind, PlacementPropagationKind::Handoff);
        assert_eq!(
            handoff.steps,
            vec![
                PlacementPropagationStep::PrepareNewOwner {
                    keyspace_id: 7,
                    owner_store_id: 4096,
                    owner_epoch: 2,
                },
                PlacementPropagationStep::FreezeOldOwner {
                    keyspace_id: 7,
                    owner_store_id: 2048,
                    owner_epoch: 1,
                },
                PlacementPropagationStep::CommitDesiredPlacement {
                    keyspace_id: 7,
                    owner_store_id: 4096,
                    owner_epoch: 2,
                },
                PlacementPropagationStep::ActivateNewOwner {
                    keyspace_id: 7,
                    owner_store_id: 4096,
                    owner_epoch: 2,
                },
                PlacementPropagationStep::RefreshOwnerDiscovery {
                    keyspace_id: 7,
                    owner_store_id: 4096,
                    owner_epoch: 2,
                },
            ]
        );
        let handoff_discovery = handoff.discovery_plane_handoff_plan();
        assert_eq!(
            handoff_discovery.steps,
            vec![
                DiscoveryPlaneHandoffStep::StopHeartbeats {
                    keyspace_id: 7,
                    owner_store_id: 2048,
                    owner_epoch: 1,
                },
                DiscoveryPlaneHandoffStep::StartHeartbeats {
                    keyspace_id: 7,
                    owner_store_id: 4096,
                    owner_epoch: 2,
                },
            ]
        );
        assert_eq!(handoff_discovery.max_concurrent_heartbeat_owners(), 1);
        assert_eq!(
            handoff.cdc_re_registration_expectation(),
            CdcReRegistrationExpectation::RediscoverThroughPd
        );
    }

    #[test]
    fn test_placement_controller_state_rejects_stale_handoff_plan() {
        let mut config = ReplicationWorkerConfig::default();
        config.grpc_addr = "127.0.0.1:20176".to_string();
        config.advertise_addr = "replication-worker-0:20176".to_string();
        config.merged_engine.merged_store_id = 2048;

        let mut controller = PlacementControllerState::default();
        let mut current = KeyspacePlacement::new_local(22, &config);
        current.ownership.owner_epoch = 5;
        assert_eq!(
            controller.apply_desired(current.clone()),
            PlacementApplyResult::Inserted
        );

        let mut stale = current.clone();
        stale.ownership.owner_store_id = 4096;
        stale.ownership.owner_epoch = 4;
        stale.discovery.grpc_addr = "127.0.0.1:30176".to_string();
        stale.discovery.advertise_addr = "replication-worker-1:20176".to_string();
        let plan = controller.plan_desired_change(stale);
        assert_eq!(plan.apply_result, PlacementApplyResult::RejectedStale);
        assert_eq!(plan.kind, PlacementPropagationKind::Noop);
        assert!(plan.steps.is_empty());
        assert!(plan.discovery_plane_handoff_plan().steps.is_empty());
        assert_eq!(
            plan.discovery_plane_handoff_plan()
                .max_concurrent_heartbeat_owners(),
            1
        );
        assert_eq!(
            plan.cdc_re_registration_expectation(),
            CdcReRegistrationExpectation::KeepCurrentStream
        );
        assert!(controller.plan_handoff(plan.next.clone()).is_none());
    }
}
