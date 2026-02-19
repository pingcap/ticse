// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Lazy shard loading helpers for `ReplicationWorker`.

use std::sync::Arc;

use api_version::api_v2::{KEYSPACE_PREFIX_LEN, TIDB_META_KEY_PREFIX};
use dashmap::DashSet;
use merged_engine::PinnedShardPolicy;
use raft::StateRole;
use raftstore::coprocessor::{
    Coprocessor, ObserverContext, RegionChangeEvent, RegionChangeObserver,
};
use serde_derive::{Deserialize, Serialize};
use tikv_util::{codec::bytes::encode_bytes, config::ReadableDuration, error, mpsc::Sender};

use super::*;
use crate::{CdcMsg, PinnedLoadTrigger};

const TIDB_META_INNER_START_KEY: [u8; 1] = [TIDB_META_KEY_PREFIX];
const TIDB_META_INNER_END_KEY: [u8; 1] = [TIDB_META_KEY_PREFIX + 1];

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
        merged_engine::util::ranges_intersect(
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
        merged_engine::util::ranges_intersect(
            region.get_start_key(),
            region.get_end_key(),
            &start_enc,
            &end_enc,
        )
    }

    fn should_pin_inner_key(&self, key: &[u8]) -> bool {
        key.first().is_some_and(|b| *b == TIDB_META_KEY_PREFIX)
    }

    fn should_pin_inner_range(&self, start_key: &[u8], end_key: &[u8]) -> bool {
        merged_engine::util::ranges_intersect(
            start_key,
            end_key,
            &TIDB_META_INNER_START_KEY,
            &TIDB_META_INNER_END_KEY,
        )
    }
}

#[derive(Clone)]
pub(in crate::worker) struct PinnedRegionObserver {
    sender: Sender<CdcMsg>,
    enabled_keyspaces: Arc<DashSet<u32>>,
    pinned_policy: Arc<dyn PinnedShardPolicy>,
}

impl PinnedRegionObserver {
    pub(in crate::worker) fn new(
        sender: Sender<CdcMsg>,
        pinned_policy: Arc<dyn PinnedShardPolicy>,
        enabled_keyspaces: Arc<DashSet<u32>>,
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

        if !self.enabled_keyspaces.contains(&keyspace_id) {
            return;
        }

        if !self.pinned_policy.should_pin_region(region) {
            return;
        }

        if let Err(err) = self.sender.send(CdcMsg::EnsurePinnedShardLoaded {
            region_id,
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
    pub lazy_load_shards: bool,

    /// Maximum number of region shard loads in-flight.
    ///
    /// A single region load includes the prepare stage (remote file prefetch)
    /// and the load+recover stage (ingest + raft-log recovery into kvengine).
    pub load_shard_concurrency_limit: usize,

    /// Timeout for a single region shard load attempt (prepare + load +
    /// recover).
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
            lazy_load_shards: false,
            load_shard_concurrency_limit: 4,
            shard_load_timeout: ReadableDuration::minutes(5),
            pending_registers_per_region_limit: 64,
            pending_registers_total_limit: 4096,
        }
    }
}

#[derive(Default)]
pub(super) struct LazyLoadState {
    /// Pending CDC register requests waiting for per-region shard loading.
    pub(super) pending_registers: HashMap<u64 /* region_id */, Vec<PendingRegister>>,
    pub(super) pending_registers_total: usize,

    /// In-flight per-region shard loads, deduplicated by region.
    pub(super) in_flight_shard_loads: HashMap<u64 /* region_id */, InFlightShardLoadState>,
}

struct LazyLoadRegionInfo {
    keyspace_id: u32,
    region_ver: u64,
    should_pin: bool,
}

impl ReplicationWorker {
    pub(super) fn handle_register_lazy_missing_shard(
        &mut self,
        request: ChangeDataRequest,
        conn_id: ConnId,
    ) -> Result<()> {
        let region_id = request.region_id;
        let request_ver = request.get_region_epoch().get_version();

        if !self.conns.contains_key(&conn_id) {
            // Connection has been closed.
            return Ok(());
        }

        let Some((_keyspace_id, region_ver)) = self.validate_region_without_shard(region_id) else {
            self.send_region_not_found(conn_id, &request);
            return Ok(());
        };
        if region_ver != request_ver {
            self.send_epoch_not_match(conn_id, &request);
            return Ok(());
        }

        let enqueued = self.enqueue_pending_register(region_id, conn_id, request);
        if !enqueued {
            return Ok(());
        }
        self.ensure_region_shard_load_scheduled(region_id);
        Ok(())
    }

    fn validate_region_without_shard(
        &mut self,
        region_id: u64,
    ) -> Option<(u32 /* keyspace_id */, u64 /* region_ver */)> {
        let info = self.load_lazy_load_region_info(region_id)?;
        Some((info.keyspace_id, info.region_ver))
    }

    fn load_lazy_load_region_info(&mut self, region_id: u64) -> Option<LazyLoadRegionInfo> {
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
        if !self.keyspaces.contains_key(&keyspace_id) {
            return None;
        }
        let region_ver = region.get_region_epoch().get_version();
        let should_pin = match &self.load_shards_mode {
            LoadShardsMode::Lazy { pinned_policy } => pinned_policy.should_pin_region(region),
            LoadShardsMode::EagerAll => false,
        };
        Some(LazyLoadRegionInfo {
            keyspace_id,
            region_ver,
            should_pin,
        })
    }

    fn enqueue_pending_register(
        &mut self,
        region_id: u64,
        conn_id: ConnId,
        request: ChangeDataRequest,
    ) -> bool {
        let request_id = request.get_request_id();
        let pending = self
            .lazy_state
            .pending_registers
            .entry(region_id)
            .or_default();
        if pending
            .iter()
            .any(|p| p.conn_id == conn_id && p.request.get_request_id() == request_id)
        {
            info!("handle_register: duplicated pending register, skip"; "conn" => ?conn_id, "request" => request_id, "region" => region_id);
            return false;
        }

        if pending.len() >= self.config.lazy_load.pending_registers_per_region_limit {
            self.send_server_is_busy(
                conn_id,
                &request,
                "too many pending register requests for region".to_string(),
            );
            return false;
        }
        if self.lazy_state.pending_registers_total
            >= self.config.lazy_load.pending_registers_total_limit
        {
            self.send_server_is_busy(
                conn_id,
                &request,
                "too many pending register requests".to_string(),
            );
            return false;
        }

        pending.push(PendingRegister { conn_id, request });
        self.lazy_state.pending_registers_total += 1;
        true
    }

    fn ensure_region_shard_load_scheduled(&mut self, region_id: u64) {
        if self
            .lazy_state
            .in_flight_shard_loads
            .contains_key(&region_id)
        {
            return;
        }

        self.lazy_state.in_flight_shard_loads.insert(
            region_id,
            InFlightShardLoadState {
                started_at: Instant::now_coarse(),
                retry_backoff: Duration::from_millis(100),
            },
        );
        self.schedule_region_shard_load_attempt(region_id, Duration::ZERO);
    }

    pub(super) fn handle_ensure_pinned_shard_loaded(
        &mut self,
        region_id: u64,
        trigger: PinnedLoadTrigger,
    ) -> Result<()> {
        if !matches!(&self.load_shards_mode, LoadShardsMode::Lazy { .. }) {
            return Ok(());
        }

        let kv = self.merged_engine.get_kv();
        if kv.get_shard(region_id).is_some() {
            return Ok(());
        }
        if self
            .lazy_state
            .in_flight_shard_loads
            .contains_key(&region_id)
        {
            return Ok(());
        }

        let Some(info) = self.load_lazy_load_region_info(region_id) else {
            return Ok(());
        };
        if !info.should_pin {
            return Ok(());
        }

        info!("ensure pinned shard load";
            "keyspace" => info.keyspace_id,
            "region" => region_id,
            "trigger" => ?trigger,
        );
        self.ensure_region_shard_load_scheduled(region_id);
        Ok(())
    }

    fn schedule_region_shard_load_attempt(&mut self, region_id: u64, delay: Duration) {
        let Some(load_state) = self.lazy_state.in_flight_shard_loads.get(&region_id) else {
            return;
        };
        let started_at = load_state.started_at;
        let timeout = self.config.lazy_load.shard_load_timeout.0;

        let runtime = self.runtime.handle().clone();
        let tx = self.tx.clone();
        let semaphore = self.shard_load_concurrency_limit.clone();
        let meta_pack_compact_keeper = self.merged_engine.get_meta_pack_compact_keeper();
        let kv = self.merged_engine.get_kv();
        let raft = self.merged_engine.get_raft();
        let merged_store_id = self.merged_store_id();
        tokio::spawn(tikv_util::init_task_local(async move {
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }

            let elapsed = started_at.saturating_elapsed();
            let Some(remaining) = timeout.checked_sub(elapsed) else {
                let _ = tx.send(CdcMsg::LoadRegionShard {
                    region_id,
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
                    prepare_res: Err(Error::ShardLoadTimeout { region_id }),
                    permit: None,
                    compact_guard: None,
                });
                return;
            };
            let compact_guard = meta_pack_compact_keeper.map(|x| x.pause());

            let prepare_task = runtime.spawn_blocking(move || {
                tikv_util::init_task_local_sync(|| {
                    let Some(meta) = rfstore::store::peer_storage::load_engine_meta(
                        &raft,
                        merged_store_id,
                        region_id,
                    ) else {
                        // Meta is not ready yet (e.g. the region is newly inserted but has not
                        // been preprocessed by `sync_merged`).
                        return Ok(());
                    };
                    let mut metas = HashMap::default();
                    metas.insert(meta.id, meta);
                    kv.prepare_shards(&metas).map_err(|e| {
                        Error::OtherError(box_err!(
                            "prepare shard meta failed, region {}: {:?}",
                            region_id,
                            e
                        ))
                    })?;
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
                prepare_res,
                permit: Some(permit),
                compact_guard,
            });
        }));
    }

    fn take_pending_registers(&mut self, region_id: u64) -> Vec<PendingRegister> {
        let pending = self
            .lazy_state
            .pending_registers
            .remove(&region_id)
            .unwrap_or_default();
        self.lazy_state.pending_registers_total = self
            .lazy_state
            .pending_registers_total
            .saturating_sub(pending.len());
        pending
    }

    fn record_shard_load_attempt_result(state: &InFlightShardLoadState, result: &'static str) {
        REP_SHARD_LOAD_DURATION.observe(state.started_at.saturating_elapsed().as_secs_f64());
        REP_SHARD_LOAD_TOTAL.with_label_values(&[result]).inc();
    }

    fn record_in_flight_shard_load_attempt(&self, region_id: u64, result: &'static str) {
        let Some(state) = self.lazy_state.in_flight_shard_loads.get(&region_id) else {
            return;
        };
        Self::record_shard_load_attempt_result(state, result);
    }

    fn finish_in_flight_shard_load(&mut self, region_id: u64, result: &'static str) {
        let Some(state) = self.lazy_state.in_flight_shard_loads.remove(&region_id) else {
            return;
        };
        Self::record_shard_load_attempt_result(&state, result);
    }

    fn schedule_pinned_region_shard_load_retry(
        &mut self,
        region_id: u64,
        keyspace_id: u32,
        reason: &str,
    ) {
        const MAX_RETRY_BACKOFF: Duration = Duration::from_secs(30);

        // Stop retrying if the shard is already loaded.
        if self.merged_engine.get_kv().get_shard(region_id).is_some() {
            self.lazy_state.in_flight_shard_loads.remove(&region_id);
            return;
        }

        let Some(state) = self.lazy_state.in_flight_shard_loads.get_mut(&region_id) else {
            return;
        };
        let delay = std::cmp::min(state.retry_backoff, MAX_RETRY_BACKOFF);
        state.retry_backoff = std::cmp::min(delay * 2, MAX_RETRY_BACKOFF);
        state.started_at = Instant::now_coarse();

        info!("schedule pinned region shard retry";
            "keyspace" => keyspace_id,
            "region" => region_id,
            "delay" => ?delay,
            "reason" => reason,
        );
        self.schedule_region_shard_load_attempt(region_id, delay);
    }

    pub(super) fn handle_load_region_shard(
        &mut self,
        region_id: u64,
        prepare_res: Result<()>,
        permit: Option<OwnedSemaphorePermit>,
        compact_guard: Option<tiny_meta::CompactPauseGuard>,
    ) -> Result<()> {
        let res = (|| -> Result<()> {
            // Stale async task result after cancellation.
            if !self
                .lazy_state
                .in_flight_shard_loads
                .contains_key(&region_id)
            {
                return Ok(());
            }

            let has_pending_registers = self.lazy_state.pending_registers.contains_key(&region_id);

            // Re-check region/keyspace validity. The region may have been removed or the
            // keyspace may have been deleted while the shard load was in-flight.
            let Some(region_info) = self.load_lazy_load_region_info(region_id) else {
                let pending = self.take_pending_registers(region_id);
                for p in pending {
                    self.send_region_not_found(p.conn_id, &p.request);
                }
                self.finish_in_flight_shard_load(region_id, "error");
                return Ok(());
            };

            // Keep the shard-load pipeline alive when there are no pending CDC
            // registers only if the region is still pinned under the current policy.
            if !has_pending_registers && !region_info.should_pin {
                self.lazy_state.in_flight_shard_loads.remove(&region_id);
                return Ok(());
            }

            let timeout = self.config.lazy_load.shard_load_timeout.0;
            let timed_out = self
                .lazy_state
                .in_flight_shard_loads
                .get(&region_id)
                .is_some_and(|s| s.started_at.saturating_elapsed() >= timeout);
            if timed_out {
                let pending = self.take_pending_registers(region_id);
                for p in pending {
                    self.send_server_is_busy(
                        p.conn_id,
                        &p.request,
                        "shard load timeout".to_string(),
                    );
                }
                if region_info.should_pin {
                    self.record_in_flight_shard_load_attempt(region_id, "timeout");
                    self.schedule_pinned_region_shard_load_retry(
                        region_id,
                        region_info.keyspace_id,
                        "shard load timeout",
                    );
                } else {
                    self.finish_in_flight_shard_load(region_id, "timeout");
                }
                return Ok(());
            }

            if let Err(err) = prepare_res {
                let pending = self.take_pending_registers(region_id);
                let (reason, result) = if matches!(err, Error::ShardLoadTimeout { .. }) {
                    ("shard load timeout".to_string(), "timeout")
                } else {
                    (format!("prepare shard failed: {}", err), "error")
                };
                for p in pending {
                    self.send_server_is_busy(p.conn_id, &p.request, reason.clone());
                }
                if region_info.should_pin {
                    self.record_in_flight_shard_load_attempt(region_id, result);
                    self.schedule_pinned_region_shard_load_retry(
                        region_id,
                        region_info.keyspace_id,
                        reason.as_str(),
                    );
                } else {
                    self.finish_in_flight_shard_load(region_id, result);
                }
                return Ok(());
            }

            match self.merged_engine.load_region_shard(region_id) {
                Ok(()) => {
                    let shard = match self.merged_engine.get_kv().get_shard(region_id) {
                        Some(shard) => shard,
                        None => {
                            return Err(Error::OtherError(box_err!(
                                "load_region_shard succeeded but shard is missing: {}",
                                region_id
                            )));
                        }
                    };
                    let pending = self.take_pending_registers(region_id);
                    self.finish_in_flight_shard_load(region_id, "ok");
                    for PendingRegister { conn_id, request } in pending {
                        if !self.conns.contains_key(&conn_id) {
                            continue;
                        }
                        if let Err(err) =
                            self.handle_register_with_shard(request, conn_id, shard.clone())
                        {
                            error!("handle_load_region_shard: resume register failed"; "region" => region_id, "conn" => ?conn_id, "err" => ?err);
                        }
                    }
                    Ok(())
                }
                Err(merged_engine::Error::ShardMetaNotReady(_)) => {
                    let Some(load_state) =
                        self.lazy_state.in_flight_shard_loads.get_mut(&region_id)
                    else {
                        return Ok(());
                    };

                    let timeout = self.config.lazy_load.shard_load_timeout.0;
                    if load_state.started_at.saturating_elapsed() >= timeout {
                        let pending = self.take_pending_registers(region_id);
                        for p in pending {
                            self.send_server_is_busy(
                                p.conn_id,
                                &p.request,
                                "shard meta not ready".to_string(),
                            );
                        }
                        if region_info.should_pin {
                            self.record_in_flight_shard_load_attempt(region_id, "timeout");
                            self.schedule_pinned_region_shard_load_retry(
                                region_id,
                                region_info.keyspace_id,
                                "shard meta not ready timeout",
                            );
                        } else {
                            self.finish_in_flight_shard_load(region_id, "timeout");
                        }
                        return Ok(());
                    }

                    let delay = std::cmp::min(load_state.retry_backoff, Duration::from_secs(1));
                    load_state.retry_backoff = std::cmp::min(delay * 2, Duration::from_secs(1));
                    self.schedule_region_shard_load_attempt(region_id, delay);
                    Ok(())
                }
                Err(err) => {
                    let pending = self.take_pending_registers(region_id);
                    let reason = format!("load shard failed: {}", err);
                    for p in pending {
                        self.send_server_is_busy(p.conn_id, &p.request, reason.clone());
                    }
                    if region_info.should_pin {
                        self.record_in_flight_shard_load_attempt(region_id, "error");
                        self.schedule_pinned_region_shard_load_retry(
                            region_id,
                            region_info.keyspace_id,
                            reason.as_str(),
                        );
                    } else {
                        self.finish_in_flight_shard_load(region_id, "error");
                    }
                    Ok(())
                }
            }
        })();
        // Keep the concurrency permit and compaction pause guard alive until the load
        // attempt finishes (including resuming pending registers).
        drop(compact_guard);
        drop(permit);
        res
    }

    pub(super) fn remove_pending_registers_for_conn(&mut self, conn_id: ConnId) {
        if self.lazy_state.pending_registers_total == 0 {
            return;
        }

        let mut removed = 0usize;
        let mut empty_regions = Vec::new();
        for (&region_id, pending) in self.lazy_state.pending_registers.iter_mut() {
            let before = pending.len();
            pending.retain(|p| p.conn_id != conn_id);
            removed += before.saturating_sub(pending.len());
            if pending.is_empty() {
                empty_regions.push(region_id);
            }
        }

        for region_id in empty_regions {
            self.lazy_state.pending_registers.remove(&region_id);
            let keep_in_flight = self
                .lazy_state
                .in_flight_shard_loads
                .contains_key(&region_id)
                && self
                    .load_lazy_load_region_info(region_id)
                    .is_some_and(|info| info.should_pin)
                && self.merged_engine.get_kv().get_shard(region_id).is_none();
            if !keep_in_flight {
                self.lazy_state.in_flight_shard_loads.remove(&region_id);
            }
        }
        self.lazy_state.pending_registers_total = self
            .lazy_state
            .pending_registers_total
            .saturating_sub(removed);
    }

    pub(super) fn remove_pending_registers_for_request(
        &mut self,
        conn_id: ConnId,
        request_id: RequestId,
    ) {
        if self.lazy_state.pending_registers_total == 0 {
            return;
        }

        let request_id = request_id.into_inner();
        let mut removed = 0usize;
        let mut empty_regions = Vec::new();
        for (&region_id, pending) in self.lazy_state.pending_registers.iter_mut() {
            let before = pending.len();
            pending.retain(|p| !(p.conn_id == conn_id && p.request.get_request_id() == request_id));
            removed += before.saturating_sub(pending.len());
            if pending.is_empty() {
                empty_regions.push(region_id);
            }
        }

        for region_id in empty_regions {
            self.lazy_state.pending_registers.remove(&region_id);
            let keep_in_flight = self
                .lazy_state
                .in_flight_shard_loads
                .contains_key(&region_id)
                && self
                    .load_lazy_load_region_info(region_id)
                    .is_some_and(|info| info.should_pin)
                && self.merged_engine.get_kv().get_shard(region_id).is_none();
            if !keep_in_flight {
                self.lazy_state.in_flight_shard_loads.remove(&region_id);
            }
        }
        self.lazy_state.pending_registers_total = self
            .lazy_state
            .pending_registers_total
            .saturating_sub(removed);
    }

    pub(super) fn remove_pending_register_for_region(
        &mut self,
        region_id: u64,
        conn_id: ConnId,
        request_id: RequestId,
    ) {
        let Some(pending) = self.lazy_state.pending_registers.get_mut(&region_id) else {
            return;
        };
        let before = pending.len();
        let request_id = request_id.into_inner();
        pending.retain(|p| !(p.conn_id == conn_id && p.request.get_request_id() == request_id));
        self.lazy_state.pending_registers_total = self
            .lazy_state
            .pending_registers_total
            .saturating_sub(before.saturating_sub(pending.len()));
        if pending.is_empty() {
            self.lazy_state.pending_registers.remove(&region_id);
            let keep_in_flight = self
                .lazy_state
                .in_flight_shard_loads
                .contains_key(&region_id)
                && self
                    .load_lazy_load_region_info(region_id)
                    .is_some_and(|info| info.should_pin)
                && self.merged_engine.get_kv().get_shard(region_id).is_none();
            if !keep_in_flight {
                self.lazy_state.in_flight_shard_loads.remove(&region_id);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
        assert!(policy.should_pin_inner_key(b"m"));
        assert!(policy.should_pin_inner_key(b"meta"));
        assert!(!policy.should_pin_inner_key(b"a"));
        assert!(!policy.should_pin_inner_key(b""));
    }

    #[test]
    fn test_should_pin_inner_range() {
        let policy = TidbMetaPinnedShardPolicy::default();
        assert!(policy.should_pin_inner_range(b"a", b"z"));
        assert!(policy.should_pin_inner_range(b"m", b"n"));
        assert!(!policy.should_pin_inner_range(b"a", b"m"));
        assert!(!policy.should_pin_inner_range(b"n", b"z"));
    }
}
