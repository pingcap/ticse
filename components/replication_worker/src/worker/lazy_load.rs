// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Lazy shard loading helpers for `ReplicationWorker`.

use std::sync::Arc;

use api_version::api_v2::{KEYSPACE_PREFIX_LEN, TIDB_META_KEY_PREFIX};
use dashmap::DashMap;
use kvengine::table::InnerKey;
use merged_engine::PinnedShardPolicy;
use raft::StateRole;
use raftstore::coprocessor::{
    Coprocessor, ObserverContext, RegionChangeEvent, RegionChangeObserver,
};
use serde_derive::{Deserialize, Serialize};
use tikv_util::{codec::bytes::encode_bytes, config::ReadableDuration, error, mpsc::Sender};

use super::*;
use crate::{CdcMsg, KeyspaceIncarnation, PinnedLoadTrigger};

const TIDB_META_INNER_START_KEY: [u8; 1] = [TIDB_META_KEY_PREFIX];
const TIDB_META_INNER_END_KEY: [u8; 1] = [TIDB_META_KEY_PREFIX + 1];

#[derive(Clone, Copy, Debug)]
enum ShardLoadResult {
    Ok,
    Error,
    Timeout,
    Canceled,
    Destroyed,
}

impl ShardLoadResult {
    fn report_metric(self) {
        match self {
            ShardLoadResult::Ok => REP_SHARD_LOAD_TOTAL.ok.inc(),
            ShardLoadResult::Error => REP_SHARD_LOAD_TOTAL.error.inc(),
            ShardLoadResult::Timeout => REP_SHARD_LOAD_TOTAL.timeout.inc(),
            ShardLoadResult::Canceled => REP_SHARD_LOAD_TOTAL.canceled.inc(),
            ShardLoadResult::Destroyed => REP_SHARD_LOAD_TOTAL.destroyed.inc(),
        }
    }
}

#[derive(Default)]
pub(in crate::worker) struct TidbMetaPinnedShardPolicy {}

impl TidbMetaPinnedShardPolicy {
    // Keep this aligned with `kvengine::table::InnerKey::trim_keyspace`.
    fn trim_keyspace(key: &[u8]) -> &[u8] {
        if ApiV2::is_txn_key(key) {
            &key[KEYSPACE_PREFIX_LEN..]
        } else {
            key
        }
    }

    fn tidb_meta_key_range_raw(keyspace_id: u32) -> (Vec<u8>, Vec<u8>) {
        let prefix = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
        let mut start = Vec::with_capacity(prefix.len() + 1);
        start.extend_from_slice(&prefix);
        start.push(TIDB_META_KEY_PREFIX);

        let mut end = Vec::with_capacity(prefix.len() + 1);
        end.extend_from_slice(&prefix);
        end.push(TIDB_META_KEY_PREFIX + 1);

        (start, end)
    }

    fn tidb_meta_key_range_encoded(keyspace_id: u32) -> (Vec<u8>, Vec<u8>) {
        let (start_raw, end_raw) = Self::tidb_meta_key_range_raw(keyspace_id);
        (encode_bytes(&start_raw), encode_bytes(&end_raw))
    }
}

impl PinnedShardPolicy for TidbMetaPinnedShardPolicy {
    fn should_pin_snapshot(&self, snapshot: &kvenginepb::Snapshot) -> bool {
        let start = Self::trim_keyspace(snapshot.get_outer_start());
        let end = if snapshot.get_outer_end().is_empty() {
            snapshot.get_outer_end()
        } else {
            Self::trim_keyspace(snapshot.get_outer_end())
        };
        crate::util::ranges_intersect(
            start,
            end,
            &TIDB_META_INNER_START_KEY,
            &TIDB_META_INNER_END_KEY,
        )
    }

    fn should_pin_region(&self, region: &metapb::Region) -> bool {
        let keyspace_id =
            ApiV2::get_u32_keyspace_id_by_key(region.get_start_key()).unwrap_or_default();
        let (start_enc, end_enc) = Self::tidb_meta_key_range_encoded(keyspace_id);
        // Region keys are memcomparable-encoded, so direct encoded-range
        // intersection preserves correctness without decoding bytes.
        crate::util::ranges_intersect(
            region.get_start_key(),
            region.get_end_key(),
            &start_enc,
            &end_enc,
        )
    }

    fn should_pin_inner_key(&self, key: InnerKey<'_>) -> bool {
        key.first().is_some_and(|b| *b == TIDB_META_KEY_PREFIX)
    }

    fn should_pin_inner_range(&self, start_key: InnerKey<'_>, end_key: InnerKey<'_>) -> bool {
        crate::util::ranges_intersect(
            &start_key,
            &end_key,
            &TIDB_META_INNER_START_KEY,
            &TIDB_META_INNER_END_KEY,
        )
    }
}

#[derive(Clone)]
pub(in crate::worker) struct DestroyedRegionObserver {
    sender: Sender<CdcMsg>,
    enabled_keyspaces: Arc<DashMap<u32, KeyspaceIncarnation>>,
}

impl DestroyedRegionObserver {
    pub(in crate::worker) fn new(
        sender: Sender<CdcMsg>,
        enabled_keyspaces: Arc<DashMap<u32, KeyspaceIncarnation>>,
    ) -> Self {
        Self {
            sender,
            enabled_keyspaces,
        }
    }
}

impl Coprocessor for DestroyedRegionObserver {}

impl RegionChangeObserver for DestroyedRegionObserver {
    fn on_region_changed(
        &self,
        context: &mut ObserverContext<'_>,
        event: RegionChangeEvent,
        _role: StateRole,
    ) {
        if !matches!(event, RegionChangeEvent::Destroy) {
            return;
        }

        let region = context.region();
        let region_id = region.get_id();
        let region_version = region.get_region_epoch().get_version();
        let keyspace_id =
            ApiV2::get_u32_keyspace_id_by_key(region.get_start_key()).unwrap_or_default();
        let keyspace_incarnation = self
            .enabled_keyspaces
            .get(&keyspace_id)
            .map(|entry| *entry.value());
        if let Err(err) = self.sender.send(CdcMsg::RegionDestroyed {
            region_id,
            region_version,
            keyspace_id,
            keyspace_incarnation,
        }) {
            // Should happen only on stop.
            error!(
                "DestroyedRegionObserver: send region destroyed failed";
                "region" => region_id,
                "region_version" => region_version,
                "err" => ?err,
            );
        }
    }
}

#[derive(Clone)]
pub(in crate::worker) struct PinnedRegionObserver {
    sender: Sender<CdcMsg>,
    enabled_keyspaces: Arc<DashMap<u32, KeyspaceIncarnation>>,
    pinned_policy: Arc<dyn PinnedShardPolicy>,
}

impl PinnedRegionObserver {
    pub(in crate::worker) fn new(
        sender: Sender<CdcMsg>,
        pinned_policy: Arc<dyn PinnedShardPolicy>,
        enabled_keyspaces: Arc<DashMap<u32, KeyspaceIncarnation>>,
    ) -> Self {
        Self {
            sender,
            enabled_keyspaces,
            pinned_policy,
        }
    }
}

impl Coprocessor for PinnedRegionObserver {}

impl RegionChangeObserver for PinnedRegionObserver {
    fn on_region_changed(
        &self,
        context: &mut ObserverContext<'_>,
        event: RegionChangeEvent,
        _role: StateRole,
    ) {
        match event {
            RegionChangeEvent::Create | RegionChangeEvent::Update(_) => {}
            RegionChangeEvent::Destroy
            | RegionChangeEvent::UpdateBuckets(_)
            | RegionChangeEvent::UpdateLeader(_) => return,
        }

        let region = context.region();
        let region_id = region.get_id();
        let keyspace_id =
            ApiV2::get_u32_keyspace_id_by_key(region.get_start_key()).unwrap_or_default();

        let Some(keyspace_incarnation) = self
            .enabled_keyspaces
            .get(&keyspace_id)
            .map(|entry| *entry.value())
        else {
            return;
        };

        if !self.pinned_policy.should_pin_region(region) {
            return;
        }

        if let Err(err) = self.sender.send(CdcMsg::EnsurePinnedShardLoaded {
            region_id,
            keyspace_id,
            keyspace_incarnation,
            trigger: PinnedLoadTrigger::RegionChange,
        }) {
            // Should happen only on stop.
            error!(
                "PinnedRegionObserver: send ensure pinned shard load failed";
                "region" => region_id,
                "keyspace" => keyspace_id,
                "err" => ?err,
            );
        }
    }
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct LazyLoadConfig {
    /// Whether to lazily load kvengine shards on CDC register.
    ///
    /// When enabled:
    /// - Adding a keyspace will not load all of its shards into kvengine.
    /// - merged_engine startup will not load all persisted shards into
    ///   kvengine.
    /// - A region shard will be loaded on-demand when TiCDC registers the
    ///   region.
    ///
    /// This reduces steady-state memory usage when only a subset of regions are
    /// actively replicated.
    pub enabled: bool,

    /// Maximum number of region shard loads in-flight.
    ///
    /// A single region load includes the prepare stage (remote file prefetch)
    /// and the load+recover stage (ingest + raft-log recovery into kvengine).
    pub load_shard_concurrency_limit: usize,

    /// Timeout budget for a single region shard load attempt's acquire+prepare
    /// stages.
    ///
    /// Note: the subsequent synchronous `load_region_shard` call is executed on
    /// the replication worker loop and is not bounded by this timeout.
    pub shard_load_timeout: ReadableDuration,

    /// Maximum number of pending CDC register requests per region while waiting
    /// for shard loading.
    pub pending_registers_per_region_limit: usize,

    /// Maximum number of pending CDC register requests across all regions while
    /// waiting for shard loading.
    pub pending_registers_total_limit: usize,
}

impl Default for LazyLoadConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            load_shard_concurrency_limit: 64,
            shard_load_timeout: ReadableDuration::minutes(5),
            pending_registers_per_region_limit: 32,
            pending_registers_total_limit: 1024,
        }
    }
}

pub(super) enum ShardLoadState {
    Eager,
    Lazy(LazyLoadState),
}

pub(super) struct PendingRegister {
    conn_id: ConnId,
    request: ChangeDataRequest,
    keyspace_id: u32,
    keyspace_incarnation: KeyspaceIncarnation,
}

pub(super) struct InFlightShardLoadState {
    started_at: Instant,
    attempt_token: u64,
    region_version: u64,
    keyspace_id: u32,
    keyspace_incarnation: KeyspaceIncarnation,
}

pub(super) struct LazyLoadState {
    pub(super) pinned_policy: Arc<dyn PinnedShardPolicy>,
    pub(super) shard_load_concurrency_limit: Arc<Semaphore>,
    pub(super) next_attempt_token: u64,

    /// Pending CDC register requests waiting for per-region shard loading.
    pub(super) pending_registers: HashMap<u64 /* region_id */, Vec<PendingRegister>>,
    pub(super) pending_registers_total: usize,

    /// In-flight per-region shard loads, deduplicated by region.
    pub(super) in_flight_shard_loads: HashMap<u64 /* region_id */, InFlightShardLoadState>,
}

impl LazyLoadState {
    pub(super) fn new(
        pinned_policy: Arc<dyn PinnedShardPolicy>,
        shard_load_concurrency_limit: Arc<Semaphore>,
    ) -> Self {
        Self {
            pinned_policy,
            shard_load_concurrency_limit,
            next_attempt_token: 0,
            pending_registers: HashMap::default(),
            pending_registers_total: 0,
            in_flight_shard_loads: HashMap::default(),
        }
    }

    pub(super) fn remove_region(&mut self, region_id: u64) {
        if let Some(pending) = self.pending_registers.remove(&region_id) {
            self.pending_registers_total =
                self.pending_registers_total.saturating_sub(pending.len());
        }
        self.in_flight_shard_loads.remove(&region_id);
    }

    pub(super) fn report_metrics(&self) {
        REP_SHARD_LOAD_IN_FLIGHT.set(self.in_flight_shard_loads.len() as i64);
        REP_PENDING_REGISTERS.set(self.pending_registers_total as i64);
    }
}

struct LazyLoadRegionInfo {
    keyspace_id: u32,
    region_ver: u64,
    keyspace_incarnation: KeyspaceIncarnation,
    should_pin: bool,
}

#[derive(Debug)]
enum RegionShardLoadFailure {
    Timeout(String),
    Error(String),
}

impl RegionShardLoadFailure {
    fn as_result(&self) -> ShardLoadResult {
        match self {
            RegionShardLoadFailure::Timeout(_) => ShardLoadResult::Timeout,
            RegionShardLoadFailure::Error(_) => ShardLoadResult::Error,
        }
    }

    fn message(&self) -> &str {
        match self {
            RegionShardLoadFailure::Timeout(msg) | RegionShardLoadFailure::Error(msg) => msg,
        }
    }
}

impl ReplicationWorker {
    fn lazy_state(&self) -> Option<&LazyLoadState> {
        match &self.shard_load_state {
            ShardLoadState::Lazy(state) => Some(state),
            ShardLoadState::Eager => None,
        }
    }

    fn lazy_state_mut(&mut self) -> Option<&mut LazyLoadState> {
        match &mut self.shard_load_state {
            ShardLoadState::Lazy(state) => Some(state),
            ShardLoadState::Eager => None,
        }
    }

    pub(super) fn handle_register_lazy_missing_shard(
        &mut self,
        request: ChangeDataRequest,
        conn_id: ConnId,
    ) -> Result<()> {
        let region_id = request.region_id;
        let request_id = request.request_id;
        let request_ver = request.get_region_epoch().get_version();

        let tag = self.get_region_tag(region_id, request_ver);
        debug!("{} lazy_load: handle_register_lazy_missing_shard", tag; "conn" => ?conn_id, "request" => request_id);

        if !self.conns.contains_key(&conn_id) {
            // Connection has been closed.
            return Ok(());
        }

        let Some(region_info) = self.get_region_info_from_rfengine(region_id) else {
            self.send_region_not_found(conn_id, &request);
            return Ok(());
        };
        if region_info.region_ver != request_ver {
            self.send_epoch_not_match(conn_id, &request);
            return Ok(());
        }

        let enqueued = self.enqueue_pending_register(
            region_id,
            conn_id,
            region_info.keyspace_id,
            region_info.keyspace_incarnation,
            request,
        );
        if !enqueued {
            return Ok(());
        }
        info!("{} lazy_load: enqueued pending register", tag;
            "conn" => ?conn_id, "request" => ?request_id);
        self.ensure_region_shard_load_scheduled(
            region_id,
            region_info.region_ver,
            region_info.keyspace_id,
            region_info.keyspace_incarnation,
        );
        Ok(())
    }

    fn get_region_info_from_rfengine(&self, region_id: u64) -> Option<LazyLoadRegionInfo> {
        let raft = self.merged_engine.get_raft();
        if raft.get_truncated_index(region_id) == Some(TRUNCATE_ALL_INDEX) {
            return None;
        }
        let region_state = rfstore::store::load_last_peer_state(&raft, region_id)?;
        if merged_engine::peer_is_skippable(&region_state) {
            return None;
        }

        let region = region_state.get_region();
        let keyspace_id =
            ApiV2::get_u32_keyspace_id_by_key(region.get_start_key()).unwrap_or_default();
        let keyspace_incarnation = self
            .enabled_keyspaces
            .get(&keyspace_id)
            .map(|entry| *entry.value())?;
        let region_ver = region.get_region_epoch().get_version();
        let should_pin = self
            .lazy_state()
            .is_some_and(|state| state.pinned_policy.should_pin_region(region));
        Some(LazyLoadRegionInfo {
            keyspace_id,
            region_ver,
            keyspace_incarnation,
            should_pin,
        })
    }

    fn enqueue_pending_register(
        &mut self,
        region_id: u64,
        conn_id: ConnId,
        keyspace_id: u32,
        keyspace_incarnation: KeyspaceIncarnation,
        request: ChangeDataRequest,
    ) -> bool {
        enum EnqueueAction {
            Enqueued,
            Duplicate,
            TooManyRegion,
            TooManyTotal,
        }

        let tag = self.get_region_tag(region_id, request.get_region_epoch().get_version());
        let per_region_limit = self.config.lazy_load.pending_registers_per_region_limit;
        let total_limit = self.config.lazy_load.pending_registers_total_limit;
        let request_id = request.get_request_id();
        let request_region_version = request.get_region_epoch().get_version();
        let mut superseded = Vec::new();
        let action = {
            let Some(lazy_state) = self.lazy_state_mut() else {
                debug_assert!(false, "enqueue_pending_register in eager mode");
                return false;
            };
            let pending_registers_total = lazy_state.pending_registers_total;
            let pending = lazy_state.pending_registers.entry(region_id).or_default();
            pending.retain(|p| {
                let matched = p.conn_id == conn_id && p.request.get_request_id() == request_id;
                if matched
                    && (p.keyspace_incarnation != keyspace_incarnation
                        || p.request.get_region_epoch().get_version() != request_region_version)
                {
                    superseded.push((
                        p.conn_id,
                        p.request.clone(),
                        p.keyspace_incarnation == keyspace_incarnation,
                    ));
                    return false;
                }
                true
            });
            lazy_state.pending_registers_total = lazy_state
                .pending_registers_total
                .saturating_sub(superseded.len());
            if pending.iter().any(|p| {
                p.conn_id == conn_id
                    && p.request.get_request_id() == request_id
                    && p.keyspace_incarnation == keyspace_incarnation
            }) {
                EnqueueAction::Duplicate
            } else if pending.len() >= per_region_limit {
                EnqueueAction::TooManyRegion
            } else if pending_registers_total >= total_limit {
                EnqueueAction::TooManyTotal
            } else {
                pending.push(PendingRegister {
                    conn_id,
                    request: request.clone(),
                    keyspace_id,
                    keyspace_incarnation,
                });
                lazy_state.pending_registers_total += 1;
                EnqueueAction::Enqueued
            }
        };

        for (conn_id, request, same_incarnation) in superseded {
            if same_incarnation {
                self.send_epoch_not_match(conn_id, &request);
            } else {
                self.send_region_not_found(conn_id, &request);
            }
        }
        match action {
            EnqueueAction::Enqueued => true,
            EnqueueAction::Duplicate => {
                info!("{} lazy_load: duplicated pending register, skip", tag; "conn" => ?conn_id, "request" => request_id);
                false
            }
            EnqueueAction::TooManyRegion => {
                self.send_server_is_busy(
                    conn_id,
                    &request,
                    "too many pending register requests for region".to_string(),
                );
                false
            }
            EnqueueAction::TooManyTotal => {
                self.send_server_is_busy(
                    conn_id,
                    &request,
                    "too many pending register requests".to_string(),
                );
                false
            }
        }
    }

    fn ensure_region_shard_load_scheduled(
        &mut self,
        region_id: u64,
        region_version: u64,
        keyspace_id: u32,
        keyspace_incarnation: KeyspaceIncarnation,
    ) {
        let Some(lazy_state) = self.lazy_state_mut() else {
            return;
        };
        if let Some(load_state) = lazy_state.in_flight_shard_loads.get(&region_id) {
            if load_state.keyspace_incarnation > keyspace_incarnation {
                return;
            }
            if load_state.keyspace_incarnation == keyspace_incarnation {
                if load_state.region_version > region_version {
                    return;
                }
                if load_state.region_version == region_version {
                    return;
                }
            }
        }

        let attempt_token = lazy_state.next_attempt_token;
        lazy_state.next_attempt_token = lazy_state.next_attempt_token.wrapping_add(1);
        lazy_state.in_flight_shard_loads.insert(
            region_id,
            InFlightShardLoadState {
                started_at: Instant::now_coarse(),
                attempt_token,
                region_version,
                keyspace_id,
                keyspace_incarnation,
            },
        );
        self.schedule_region_shard_load_attempt(region_id);
    }

    pub(super) fn handle_ensure_pinned_shard_loaded(
        &mut self,
        region_id: u64,
        keyspace_id: u32,
        keyspace_incarnation: KeyspaceIncarnation,
        trigger: PinnedLoadTrigger,
    ) -> Result<()> {
        let Some(lazy_state) = self.lazy_state() else {
            return Ok(());
        };

        let kv = self.merged_engine.get_kv();
        if kv.get_shard(region_id).is_some() {
            return Ok(());
        }
        if lazy_state.in_flight_shard_loads.contains_key(&region_id) {
            return Ok(());
        }

        let Some(info) = self.get_region_info_from_rfengine(region_id) else {
            return Ok(());
        };
        if info.keyspace_id != keyspace_id || info.keyspace_incarnation != keyspace_incarnation {
            return Ok(());
        }
        if !info.should_pin {
            return Ok(());
        }
        let tag = self.get_region_tag(region_id, info.region_ver);
        info!("{} lazy_load: ensure pinned shard load", tag; "trigger" => ?trigger);
        self.ensure_region_shard_load_scheduled(
            region_id,
            info.region_ver,
            info.keyspace_id,
            info.keyspace_incarnation,
        );
        Ok(())
    }

    fn schedule_region_shard_load_attempt(&mut self, region_id: u64) {
        let Some((
            started_at,
            attempt_token,
            region_version,
            keyspace_id,
            keyspace_incarnation,
            semaphore,
        )) = self.lazy_state().and_then(|state| {
            state
                .in_flight_shard_loads
                .get(&region_id)
                .map(|load_state| {
                    (
                        load_state.started_at,
                        load_state.attempt_token,
                        load_state.region_version,
                        load_state.keyspace_id,
                        load_state.keyspace_incarnation,
                        state.shard_load_concurrency_limit.clone(),
                    )
                })
        })
        else {
            return;
        };
        let timeout = self.config.lazy_load.shard_load_timeout.0;

        let runtime = self.runtime.handle().clone();
        let tx = self.tx.clone();
        let scheduler = self.scheduler();
        let meta_pack_compact_keeper = self.merged_engine.get_meta_pack_compact_keeper();
        let kv = self.merged_engine.get_kv();
        tokio::spawn(tikv_util::init_task_local(async move {
            let elapsed = started_at.saturating_elapsed();
            let Some(remaining) = timeout.checked_sub(elapsed) else {
                let _ = tx.send(CdcMsg::LoadRegionShard {
                    region_id,
                    region_version,
                    keyspace_id,
                    keyspace_incarnation,
                    attempt_token,
                    prepare_res: Err(Error::ShardLoadTimeout { region_id }),
                    permit: None,
                    compact_guard: None,
                });
                return;
            };

            let permit = match tokio::time::timeout(remaining, semaphore.acquire_owned()).await {
                Ok(Ok(permit)) => permit,
                Ok(Err(err)) => {
                    let _ = tx.send(CdcMsg::LoadRegionShard {
                        region_id,
                        region_version,
                        keyspace_id,
                        keyspace_incarnation,
                        attempt_token,
                        prepare_res: Err(Error::Stopped(format!(
                            "shard load semaphore closed: {:?}",
                            err
                        ))),
                        permit: None,
                        compact_guard: None,
                    });
                    return;
                }
                Err(_) => {
                    let _ = tx.send(CdcMsg::LoadRegionShard {
                        region_id,
                        region_version,
                        keyspace_id,
                        keyspace_incarnation,
                        attempt_token,
                        prepare_res: Err(Error::ShardLoadTimeout { region_id }),
                        permit: None,
                        compact_guard: None,
                    });
                    return;
                }
            };

            let elapsed = started_at.saturating_elapsed();
            let Some(remaining) = timeout.checked_sub(elapsed) else {
                drop(permit);
                let _ = tx.send(CdcMsg::LoadRegionShard {
                    region_id,
                    region_version,
                    keyspace_id,
                    keyspace_incarnation,
                    attempt_token,
                    prepare_res: Err(Error::ShardLoadTimeout { region_id }),
                    permit: None,
                    compact_guard: None,
                });
                return;
            };
            let compact_guard = meta_pack_compact_keeper.map(|x| x.pause());

            let prepare_task = runtime.spawn_blocking(move || {
                tikv_util::init_task_local_sync(|| {
                    let mut metas = HashMap::default();
                    for _ in 0..2 {
                        // Fetch latest shard meta through the main loop so this per-region
                        // path follows the same consistency model as keyspace-meta loading.
                        let meta =
                            Self::load_region_shard_meta_via_scheduler(region_id, &scheduler)?;
                        let mut latest = StdHashMap::with_capacity(1);
                        latest.insert(meta.id, meta);
                        Self::retain_and_diff_shard_metas(&mut metas, latest);
                        if metas.is_empty() {
                            continue;
                        }
                        kv.prepare_shards(&metas).map_err(|e| {
                            Error::OtherError(box_err!(
                                "prepare shard meta failed, region {}: {:?}",
                                region_id,
                                e
                            ))
                        })?;
                    }
                    Ok(())
                })
            });

            let prepare_res = match tokio::time::timeout(remaining, prepare_task).await {
                Ok(Ok(res)) => res,
                Ok(Err(err)) if err.is_panic() => std::panic::resume_unwind(err.into_panic()),
                Ok(Err(err)) => Err(Error::OtherError(box_err!(
                    "prepare shard join error, region {}: {:?}",
                    region_id,
                    err
                ))),
                Err(_) => Err(Error::ShardLoadTimeout { region_id }),
            };

            let _ = tx.send(CdcMsg::LoadRegionShard {
                region_id,
                region_version,
                keyspace_id,
                keyspace_incarnation,
                attempt_token,
                prepare_res,
                permit: Some(permit),
                compact_guard,
            });
        }));
    }

    fn take_pending_registers(&mut self, region_id: u64) -> Vec<PendingRegister> {
        let Some(lazy_state) = self.lazy_state_mut() else {
            return vec![];
        };
        let pending = lazy_state
            .pending_registers
            .remove(&region_id)
            .unwrap_or_default();
        lazy_state.pending_registers_total = lazy_state
            .pending_registers_total
            .saturating_sub(pending.len());
        pending
    }

    fn record_shard_load_attempt_result(state: &InFlightShardLoadState, result: ShardLoadResult) {
        REP_SHARD_LOAD_DURATION.observe(state.started_at.saturating_elapsed().as_secs_f64());
        result.report_metric();
    }

    fn record_stale_shard_load_attempt() {
        // The stale attempt has been superseded by a newer in-flight attempt.
        // Keep only the result counter to avoid attributing duration to the new
        // attempt.
        ShardLoadResult::Canceled.report_metric();
    }

    fn finish_in_flight_shard_load(&mut self, region_id: u64, result: ShardLoadResult) {
        let Some(state) = self
            .lazy_state_mut()
            .and_then(|lazy_state| lazy_state.in_flight_shard_loads.remove(&region_id))
        else {
            return;
        };
        Self::record_shard_load_attempt_result(&state, result);
    }

    fn is_region_shard_load_timed_out(&self, region_id: u64) -> bool {
        let timeout = self.config.lazy_load.shard_load_timeout.0;
        self.lazy_state()
            .and_then(|state| state.in_flight_shard_loads.get(&region_id))
            .is_some_and(|state| state.started_at.saturating_elapsed() >= timeout)
    }

    fn handle_region_shard_load_failure(
        &mut self,
        region_id: u64,
        failure: RegionShardLoadFailure,
    ) {
        let tag = self.get_region_tag(region_id, 0);
        warn!("{} lazy_load: shard load failure: {:?}", tag, failure);

        let reason = failure.message().to_string();
        let pending = self.take_pending_registers(region_id);
        for p in pending {
            self.send_server_is_busy(p.conn_id, &p.request, reason.clone());
        }
        self.finish_in_flight_shard_load(region_id, failure.as_result());
    }

    pub(super) fn handle_region_destroyed_in_lazy_state(&mut self, region_id: u64) {
        if self.lazy_state().is_none() {
            return;
        }

        let pending = self.take_pending_registers(region_id);
        for p in pending {
            self.send_region_not_found(p.conn_id, &p.request);
        }
        self.finish_in_flight_shard_load(region_id, ShardLoadResult::Destroyed);
    }

    pub(super) fn handle_keyspace_removed_in_lazy_state(
        &mut self,
        keyspace_id: u32,
        keyspace_incarnation: KeyspaceIncarnation,
    ) {
        let Some(_) = self.lazy_state_mut() else {
            return;
        };

        let mut removed_requests = Vec::new();
        let mut empty_regions = Vec::new();
        let in_flight_regions = {
            let state = self.lazy_state_mut().unwrap();
            for (&region_id, pending) in state.pending_registers.iter_mut() {
                pending.retain(|entry| {
                    let matched = entry.keyspace_id == keyspace_id
                        && entry.keyspace_incarnation == keyspace_incarnation;
                    if matched {
                        removed_requests.push((entry.conn_id, entry.request.clone()));
                    }
                    !matched
                });
                if pending.is_empty() {
                    empty_regions.push(region_id);
                }
            }
            for region_id in &empty_regions {
                state.pending_registers.remove(region_id);
            }
            state.pending_registers_total = state
                .pending_registers_total
                .saturating_sub(removed_requests.len());
            state
                .in_flight_shard_loads
                .iter()
                .filter_map(|(&region_id, load_state)| {
                    (load_state.keyspace_id == keyspace_id
                        && load_state.keyspace_incarnation == keyspace_incarnation)
                        .then_some(region_id)
                })
                .collect::<Vec<_>>()
        };
        for (conn_id, request) in removed_requests {
            self.send_region_not_found(conn_id, &request);
        }
        for region_id in in_flight_regions {
            self.finish_in_flight_shard_load(region_id, ShardLoadResult::Destroyed);
        }
    }

    pub(super) fn handle_load_region_shard(
        &mut self,
        region_id: u64,
        region_version: u64,
        keyspace_id: u32,
        keyspace_incarnation: KeyspaceIncarnation,
        attempt_token: u64,
        prepare_res: Result<()>,
        permit: Option<OwnedSemaphorePermit>,
        compact_guard: Option<tiny_meta::CompactPauseGuard>,
    ) -> Result<()> {
        let res = (|| -> Result<()> {
            let Some(state) = self
                .lazy_state()
                .and_then(|state| state.in_flight_shard_loads.get(&region_id))
            else {
                return Ok(());
            };
            let stale_attempt = state.attempt_token != attempt_token
                || state.region_version != region_version
                || state.keyspace_id != keyspace_id
                || state.keyspace_incarnation != keyspace_incarnation;
            if stale_attempt {
                // Stale async task result after cancellation or a new scheduling cycle
                // (e.g. deregister/re-register). Keep this attempt isolated from the current
                // in-flight state.
                Self::record_stale_shard_load_attempt();
                return Ok(());
            }

            let has_pending_registers = self
                .lazy_state()
                .is_some_and(|state| state.pending_registers.contains_key(&region_id));

            // Re-check region/keyspace validity. The region may have been removed or the
            // keyspace may have been deleted while the shard load was in-flight.
            let Some(region_info) = self.get_region_info_from_rfengine(region_id) else {
                let pending = self.take_pending_registers(region_id);
                for p in pending {
                    self.send_region_not_found(p.conn_id, &p.request);
                }
                self.finish_in_flight_shard_load(region_id, ShardLoadResult::Destroyed);
                return Ok(());
            };
            if region_info.keyspace_id != keyspace_id
                || region_info.keyspace_incarnation != keyspace_incarnation
            {
                let pending = self.take_pending_registers(region_id);
                for p in pending {
                    self.send_region_not_found(p.conn_id, &p.request);
                }
                self.finish_in_flight_shard_load(region_id, ShardLoadResult::Canceled);
                return Ok(());
            }
            if region_info.region_ver != region_version {
                let pending = self.take_pending_registers(region_id);
                for p in pending {
                    self.send_epoch_not_match(p.conn_id, &p.request);
                }
                self.finish_in_flight_shard_load(region_id, ShardLoadResult::Canceled);
                return Ok(());
            }

            // Keep the shard-load pipeline alive when there are no pending CDC
            // registers only if the region is still pinned under the current policy.
            if !has_pending_registers && !region_info.should_pin {
                self.finish_in_flight_shard_load(region_id, ShardLoadResult::Canceled);
                return Ok(());
            }

            if self.is_region_shard_load_timed_out(region_id) {
                self.handle_region_shard_load_failure(
                    region_id,
                    RegionShardLoadFailure::Timeout("shard load timeout".to_string()),
                );
                return Ok(());
            }

            if let Err(err) = prepare_res {
                let failure = if matches!(err, Error::ShardLoadTimeout { .. }) {
                    RegionShardLoadFailure::Timeout("shard load timeout".to_string())
                } else {
                    RegionShardLoadFailure::Error(format!("prepare shard failed: {}", err))
                };
                self.handle_region_shard_load_failure(region_id, failure);
                return Ok(());
            }

            let shard = match self.merged_engine.get_kv().get_shard(region_id) {
                Some(shard) => shard,
                None => match self.merged_engine.load_region_shard(region_id) {
                    Ok(()) => match self.merged_engine.get_kv().get_shard(region_id) {
                        Some(shard) => shard,
                        None => {
                            let failure = RegionShardLoadFailure::Error(format!(
                                "load_region_shard succeeded but shard is missing: {}",
                                region_id
                            ));
                            self.handle_region_shard_load_failure(region_id, failure);
                            return Ok(());
                        }
                    },
                    Err(err) => {
                        let failure =
                            RegionShardLoadFailure::Error(format!("load shard failed: {}", err));
                        self.handle_region_shard_load_failure(region_id, failure);
                        return Ok(());
                    }
                },
            };

            let pending = self.take_pending_registers(region_id);
            self.finish_in_flight_shard_load(region_id, ShardLoadResult::Ok);
            for PendingRegister {
                conn_id,
                request,
                keyspace_incarnation: pending_keyspace_incarnation,
                ..
            } in pending
            {
                if !self.conns.contains_key(&conn_id) {
                    continue;
                }
                if pending_keyspace_incarnation != keyspace_incarnation {
                    self.send_region_not_found(conn_id, &request);
                    continue;
                }
                if request.get_region_epoch().get_version() != region_version {
                    self.send_epoch_not_match(conn_id, &request);
                    continue;
                }
                // Note: Multiple SpawnScanLocks messages can be queued, but typically only
                // one real scan runs.
                let request_id = request.request_id;
                info!("{} lazy_load: resume register", shard.tag();
                    "conn" => ?conn_id, "request" => request_id);
                if let Err(err) = self.handle_register_with_shard(request, conn_id, shard.clone()) {
                    error!("{} lazy_load: resume register failed", shard.tag();
                        "conn" => ?conn_id, "request" => request_id, "err" => ?err);
                }
            }
            Ok(())
        })();
        // Keep the concurrency permit and compaction pause guard alive until the load
        // attempt finishes (including resuming pending registers).
        drop(compact_guard);
        drop(permit);
        res
    }

    pub(super) fn remove_pending_registers_for_conn(&mut self, conn_id: ConnId) {
        if self
            .lazy_state()
            .is_none_or(|state| state.pending_registers_total == 0)
        {
            return;
        }

        let mut removed = 0usize;
        let mut empty_regions = Vec::new();
        if let Some(state) = self.lazy_state_mut() {
            for (&region_id, pending) in state.pending_registers.iter_mut() {
                let before = pending.len();
                pending.retain(|p| p.conn_id != conn_id);
                removed += before.saturating_sub(pending.len());
                if pending.is_empty() {
                    empty_regions.push(region_id);
                }
            }
        }

        for region_id in empty_regions {
            if let Some(state) = self.lazy_state_mut() {
                state.pending_registers.remove(&region_id);
            }
        }
        if let Some(state) = self.lazy_state_mut() {
            state.pending_registers_total = state.pending_registers_total.saturating_sub(removed);
        }
    }

    pub(super) fn remove_pending_registers_for_request(
        &mut self,
        conn_id: ConnId,
        request_id: RequestId,
    ) {
        if self
            .lazy_state()
            .is_none_or(|state| state.pending_registers_total == 0)
        {
            return;
        }

        let request_id = request_id.into_inner();
        let mut removed = 0usize;
        let mut empty_regions = Vec::new();
        if let Some(state) = self.lazy_state_mut() {
            for (&region_id, pending) in state.pending_registers.iter_mut() {
                let before = pending.len();
                pending.retain(|p| {
                    !(p.conn_id == conn_id && p.request.get_request_id() == request_id)
                });
                removed += before.saturating_sub(pending.len());
                if pending.is_empty() {
                    empty_regions.push(region_id);
                }
            }
        }

        for region_id in empty_regions {
            if let Some(state) = self.lazy_state_mut() {
                state.pending_registers.remove(&region_id);
            }
        }
        if let Some(state) = self.lazy_state_mut() {
            state.pending_registers_total = state.pending_registers_total.saturating_sub(removed);
        }
    }

    pub(super) fn remove_pending_register_for_region(
        &mut self,
        region_id: u64,
        conn_id: ConnId,
        request_id: RequestId,
    ) {
        let request_id = request_id.into_inner();
        let mut pending_is_empty = false;
        if let Some(state) = self.lazy_state_mut() {
            let Some(pending) = state.pending_registers.get_mut(&region_id) else {
                return;
            };
            let before = pending.len();
            pending.retain(|p| !(p.conn_id == conn_id && p.request.get_request_id() == request_id));
            state.pending_registers_total = state
                .pending_registers_total
                .saturating_sub(before.saturating_sub(pending.len()));
            pending_is_empty = pending.is_empty();
        }
        if pending_is_empty {
            if let Some(state) = self.lazy_state_mut() {
                state.pending_registers.remove(&region_id);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use tikv_util::mpsc;

    use super::*;

    #[test]
    fn test_destroyed_region_observer_enqueues_msg() {
        let (tx, rx) = mpsc::unbounded();
        let observer = DestroyedRegionObserver::new(tx, Arc::new(DashMap::new()));

        let mut region = metapb::Region::default();
        region.set_id(42);
        region.mut_region_epoch().set_version(7);
        let mut ctx = ObserverContext::new(&region);

        observer.on_region_changed(&mut ctx, RegionChangeEvent::Create, StateRole::Leader);
        assert!(rx.try_recv().is_err());

        observer.on_region_changed(&mut ctx, RegionChangeEvent::Destroy, StateRole::Leader);
        match rx.try_recv().expect("region destroyed message") {
            CdcMsg::RegionDestroyed {
                region_id,
                region_version,
                keyspace_id,
                keyspace_incarnation,
            } => {
                assert_eq!(region_id, 42);
                assert_eq!(region_version, 7);
                assert_eq!(keyspace_id, 0);
                assert_eq!(keyspace_incarnation, None);
            }
            _ => panic!("unexpected message"),
        }
    }

    #[test]
    fn test_tidb_meta_key_range_raw_default_keyspace() {
        let (start, end) = TidbMetaPinnedShardPolicy::tidb_meta_key_range_raw(0);
        assert_eq!(start, b"m");
        assert_eq!(end, b"n");
    }

    #[test]
    fn test_should_pin_snapshot_default_keyspace() {
        let policy = TidbMetaPinnedShardPolicy::default();
        let mut pinned = kvenginepb::Snapshot::default();
        pinned.set_outer_start(b"m".to_vec());
        pinned.set_outer_end(b"n".to_vec());
        assert!(policy.should_pin_snapshot(&pinned));

        let mut not_pinned = kvenginepb::Snapshot::default();
        not_pinned.set_outer_start(b"a".to_vec());
        not_pinned.set_outer_end(b"b".to_vec());
        assert!(!policy.should_pin_snapshot(&not_pinned));
    }

    #[test]
    fn test_should_pin_snapshot_non_default_keyspace() {
        let policy = TidbMetaPinnedShardPolicy::default();
        let keyspace_id = 7;
        let mut prefix = ApiV2::get_keyspace_prefix_by_id(keyspace_id);

        let mut pinned = kvenginepb::Snapshot::default();
        let mut start = prefix.clone();
        start.push(b'm');
        let mut end = prefix.clone();
        end.push(b'n');
        pinned.set_outer_start(start);
        pinned.set_outer_end(end);
        assert!(policy.should_pin_snapshot(&pinned));

        let mut not_pinned = kvenginepb::Snapshot::default();
        prefix.push(b'a');
        not_pinned.set_outer_start(prefix.clone());
        prefix.pop();
        prefix.push(b'b');
        not_pinned.set_outer_end(prefix);
        assert!(!policy.should_pin_snapshot(&not_pinned));
    }

    #[test]
    fn test_should_pin_region_default_keyspace() {
        let policy = TidbMetaPinnedShardPolicy::default();
        let mut pinned = metapb::Region::default();
        pinned.set_start_key(encode_bytes(b"m"));
        pinned.set_end_key(encode_bytes(b"n"));
        assert!(policy.should_pin_region(&pinned));

        let mut not_pinned = metapb::Region::default();
        not_pinned.set_start_key(encode_bytes(b"a"));
        not_pinned.set_end_key(encode_bytes(b"b"));
        assert!(!policy.should_pin_region(&not_pinned));
    }

    #[test]
    fn test_should_pin_inner_key() {
        let policy = TidbMetaPinnedShardPolicy::default();
        assert!(policy.should_pin_inner_key(InnerKey::from_inner_buf(b"m")));
        assert!(policy.should_pin_inner_key(InnerKey::from_inner_buf(b"meta")));
        assert!(!policy.should_pin_inner_key(InnerKey::from_inner_buf(b"a")));
        assert!(!policy.should_pin_inner_key(InnerKey::from_inner_buf(b"")));
    }

    #[test]
    fn test_should_pin_inner_range() {
        let policy = TidbMetaPinnedShardPolicy::default();
        assert!(policy.should_pin_inner_range(
            InnerKey::from_inner_buf(b"a"),
            InnerKey::from_inner_buf(b"z")
        ));
        assert!(policy.should_pin_inner_range(
            InnerKey::from_inner_buf(b"m"),
            InnerKey::from_inner_buf(b"n")
        ));
        assert!(!policy.should_pin_inner_range(
            InnerKey::from_inner_buf(b"a"),
            InnerKey::from_inner_buf(b"m")
        ));
        assert!(!policy.should_pin_inner_range(
            InnerKey::from_inner_buf(b"n"),
            InnerKey::from_inner_buf(b"z")
        ));
    }
}
