// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Lazy shard loading helpers for `ReplicationWorker`.

use serde_derive::{Deserialize, Serialize};
use tikv_util::config::ReadableDuration;

use super::*;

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

pub(super) struct LazyLoadState {
    /// Pending CDC register requests waiting for per-region shard loading.
    pub(super) pending_registers: HashMap<u64 /* region_id */, Vec<PendingRegister>>,
    pub(super) pending_registers_total: usize,

    /// In-flight per-region shard loads, deduplicated by region.
    pub(super) in_flight_shard_loads: HashMap<u64 /* region_id */, InFlightShardLoadState>,

    /// Pinned region shards that should always be loaded even when
    /// `lazy_load_shards` is enabled.
    ///
    /// Currently, only TiDB meta shards are pinned.
    pub(super) pinned_regions: HashSet<u64 /* region_id */>,
    pub(super) pinned_regions_by_keyspace:
        HashMap<u32 /* keyspace_id */, HashSet<u64 /* region_id */>>,
    pub(super) last_pinned_regions_ensure: Instant,
}

impl Default for LazyLoadState {
    fn default() -> Self {
        Self {
            pending_registers: Default::default(),
            pending_registers_total: 0,
            in_flight_shard_loads: Default::default(),
            pinned_regions: Default::default(),
            pinned_regions_by_keyspace: Default::default(),
            last_pinned_regions_ensure: Instant::now_coarse(),
        }
    }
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
        let raft = self.merged_engine.get_raft();
        if raft.get_truncated_index(region_id) == Some(TRUNCATE_ALL_INDEX) {
            return None;
        }
        let region_state = rfstore::store::load_last_peer_state(&raft, region_id)?;
        if merged_engine::peer_is_skippable(&region_state) {
            return None;
        }

        let region_ver = region_state.get_region().get_region_epoch().get_version();
        let keyspace_id = match self.get_keyspace_id(region_id) {
            Some(keyspace_id) => keyspace_id,
            None => {
                let region = region_state.get_region();
                let (keyspace_id, ..) = trim_keyspace_prefix_for_encoded_range(
                    region.get_start_key(),
                    region.get_end_key(),
                )
                .ok()?;
                keyspace_id
            }
        };
        if !self.keyspaces.contains_key(&keyspace_id) {
            return None;
        }
        Some((keyspace_id, region_ver))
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

    fn schedule_region_shard_load_attempt(&mut self, region_id: u64, delay: Duration) {
        let Some(load_state) = self.lazy_state.in_flight_shard_loads.get(&region_id) else {
            return;
        };
        let timeout = self.config.lazy_load.shard_load_timeout.0;
        let elapsed = load_state.started_at.saturating_elapsed();
        let Some(remaining) = timeout.checked_sub(elapsed) else {
            return;
        };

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

            let permit = match semaphore.acquire_owned().await {
                Ok(permit) => permit,
                Err(err) => {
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

    fn finish_in_flight_shard_load(&mut self, region_id: u64, result: &'static str) {
        let Some(state) = self.lazy_state.in_flight_shard_loads.remove(&region_id) else {
            return;
        };
        REP_SHARD_LOAD_DURATION.observe(state.started_at.saturating_elapsed().as_secs_f64());
        REP_SHARD_LOAD_TOTAL.with_label_values(&[result]).inc();
    }

    pub(super) fn handle_load_region_shard(
        &mut self,
        region_id: u64,
        prepare_res: Result<()>,
        permit: Option<OwnedSemaphorePermit>,
        compact_guard: Option<tiny_meta::CompactPauseGuard>,
    ) -> Result<()> {
        let res = (|| -> Result<()> {
            if !self.lazy_state.pending_registers.contains_key(&region_id)
                && !self.lazy_state.pinned_regions.contains(&region_id)
            {
                self.lazy_state.in_flight_shard_loads.remove(&region_id);
                return Ok(());
            }

            // Re-check region/keyspace validity. The region may have been removed or the
            // keyspace may have been deleted while the shard load was
            // in-flight.
            if self.validate_region_without_shard(region_id).is_none() {
                let pending = self.take_pending_registers(region_id);
                for p in pending {
                    self.send_region_not_found(p.conn_id, &p.request);
                }
                self.finish_in_flight_shard_load(region_id, "error");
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
                self.finish_in_flight_shard_load(region_id, "timeout");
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
                self.finish_in_flight_shard_load(region_id, result);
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
                Err(merged_engine::Error::RegionShardMetaNotReady(_)) => {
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
                        self.finish_in_flight_shard_load(region_id, "timeout");
                        return Ok(());
                    }

                    let delay = load_state.retry_backoff;
                    load_state.retry_backoff =
                        std::cmp::min(load_state.retry_backoff * 2, Duration::from_secs(1));
                    self.schedule_region_shard_load_attempt(region_id, delay);
                    Ok(())
                }
                Err(err) => {
                    let pending = self.take_pending_registers(region_id);
                    let reason = format!("load shard failed: {}", err);
                    for p in pending {
                        self.send_server_is_busy(p.conn_id, &p.request, reason.clone());
                    }
                    self.finish_in_flight_shard_load(region_id, "error");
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
            self.lazy_state.in_flight_shard_loads.remove(&region_id);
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
            self.lazy_state.in_flight_shard_loads.remove(&region_id);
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
            self.lazy_state.in_flight_shard_loads.remove(&region_id);
        }
    }

    pub(super) fn handle_region_changed(
        &mut self,
        region_id: u64,
        keyspace_id: u32,
        start_key: Vec<u8>,
        end_key: Vec<u8>,
        kind: crate::RegionChangeKind,
    ) {
        if !self.config.lazy_load.lazy_load_shards {
            return;
        }

        // Pinned shard selection is per enabled keyspace.
        if !self.keyspaces.contains_key(&keyspace_id) {
            return;
        }

        if matches!(kind, crate::RegionChangeKind::Destroy) {
            if let Some(region_ids) = self
                .lazy_state
                .pinned_regions_by_keyspace
                .get_mut(&keyspace_id)
            {
                region_ids.remove(&region_id);
            }
            self.lazy_state.pinned_regions.remove(&region_id);
            return;
        }

        let (meta_start, meta_end) = tidb_meta_key_range_encoded(keyspace_id);
        let should_pin = ranges_intersect(
            start_key.as_slice(),
            end_key.as_slice(),
            meta_start.as_slice(),
            meta_end.as_slice(),
        );
        if should_pin {
            let newly_pinned = self
                .lazy_state
                .pinned_regions_by_keyspace
                .entry(keyspace_id)
                .or_default()
                .insert(region_id);
            self.lazy_state.pinned_regions.insert(region_id);

            if newly_pinned {
                info!("handle_region_changed: pin region shard";
                    "keyspace" => keyspace_id,
                    "region" => region_id,
                    "kind" => ?kind,
                );
            }

            // Schedule loading newly pinned (or still-unloaded) meta shards.
            let kv = self.merged_engine.get_kv();
            if kv.get_shard(region_id).is_none()
                && !self
                    .lazy_state
                    .in_flight_shard_loads
                    .contains_key(&region_id)
                && self.validate_region_without_shard(region_id).is_some()
            {
                info!("handle_region_changed: schedule pinned shard load";
                    "keyspace" => keyspace_id,
                    "region" => region_id,
                    "kind" => ?kind,
                );
                self.ensure_region_shard_load_scheduled(region_id);
            }
        } else {
            let was_pinned = self
                .lazy_state
                .pinned_regions_by_keyspace
                .get_mut(&keyspace_id)
                .is_some_and(|x| x.remove(&region_id));
            self.lazy_state.pinned_regions.remove(&region_id);
            if was_pinned {
                info!("handle_region_changed: unpin region shard";
                    "keyspace" => keyspace_id,
                    "region" => region_id,
                    "kind" => ?kind,
                );
            }
        }
    }

    pub(super) fn maybe_ensure_pinned_regions_loaded(&mut self) {
        if !self.config.lazy_load.lazy_load_shards {
            return;
        }
        if self.lazy_state.pinned_regions.is_empty() {
            return;
        }

        let ensure_interval = self.config.report_region_interval.0;
        if self
            .lazy_state
            .last_pinned_regions_ensure
            .saturating_elapsed()
            < ensure_interval
        {
            return;
        }

        self.lazy_state.last_pinned_regions_ensure = Instant::now_coarse();

        let kv = self.merged_engine.get_kv();
        let mut to_schedule = Vec::new();

        // `validate_region_without_shard` mutably borrows `self`, so we need to
        // copy the IDs out first.
        let pinned_region_ids: Vec<u64> = self.lazy_state.pinned_regions.iter().copied().collect();
        for region_id in pinned_region_ids {
            if kv.get_shard(region_id).is_some()
                || self
                    .lazy_state
                    .in_flight_shard_loads
                    .contains_key(&region_id)
            {
                continue;
            }
            if self.validate_region_without_shard(region_id).is_none() {
                continue;
            }
            to_schedule.push(region_id);
        }

        if to_schedule.is_empty() {
            return;
        }

        info!("maybe_ensure_pinned_regions_loaded: schedule pinned shard load";
            "scheduled" => to_schedule.len(),
        );
        for region_id in to_schedule {
            self.ensure_region_shard_load_scheduled(region_id);
        }
    }

    pub(super) fn refresh_pinned_regions(&mut self, reason: &'static str) -> Result<()> {
        debug_assert!(self.config.lazy_load.lazy_load_shards);

        self.lazy_state.last_pinned_regions_ensure = Instant::now_coarse();

        let start_time = Instant::now_coarse();
        if self.keyspaces.is_empty() {
            self.lazy_state.pinned_regions.clear();
            self.lazy_state.pinned_regions_by_keyspace.clear();
            return Ok(());
        }

        let mut meta_ranges = HashMap::with_capacity(self.keyspaces.len());
        for &keyspace_id in self.keyspaces.keys() {
            meta_ranges.insert(keyspace_id, tidb_meta_key_range_raw(keyspace_id));
        }

        let mut pinned_by_keyspace = HashMap::with_capacity(self.keyspaces.len());
        for &keyspace_id in self.keyspaces.keys() {
            pinned_by_keyspace.insert(keyspace_id, HashSet::default());
        }

        let mut recoverer = self.merged_engine.recover_handler.clone();
        recoverer
            .iterate(|cs| {
                debug_assert!(cs.has_snapshot());
                let snap = cs.get_snapshot();
                let keyspace_id =
                    ApiV2::get_u32_keyspace_id_by_key(snap.get_outer_start()).unwrap_or_default();
                let Some((meta_start, meta_end)) = meta_ranges.get(&keyspace_id) else {
                    return;
                };

                // The shard range is `[outer_start, outer_end)` where empty end means
                // "infinite".
                if ranges_intersect(
                    snap.get_outer_start(),
                    snap.get_outer_end(),
                    meta_start.as_slice(),
                    meta_end.as_slice(),
                ) {
                    pinned_by_keyspace
                        .entry(keyspace_id)
                        .or_default()
                        .insert(cs.shard_id);
                }
            })
            .map_err(merged_engine::Error::from)?;

        // Filter out candidates that are already tombstone/uninitialized/merged.
        for region_ids in pinned_by_keyspace.values_mut() {
            region_ids.retain(|&region_id| self.validate_region_without_shard(region_id).is_some());
        }

        self.lazy_state.pinned_regions_by_keyspace = pinned_by_keyspace;
        self.lazy_state.pinned_regions.clear();

        let mut total_pinned = 0usize;
        for region_ids in self.lazy_state.pinned_regions_by_keyspace.values() {
            total_pinned = total_pinned.saturating_add(region_ids.len());
            self.lazy_state
                .pinned_regions
                .extend(region_ids.iter().copied());
        }

        let kv = self.merged_engine.get_kv();
        let mut to_schedule: Vec<(u32, u64)> = Vec::new();
        for (&keyspace_id, region_ids) in &self.lazy_state.pinned_regions_by_keyspace {
            if region_ids.is_empty() {
                warn!("refresh_pinned_regions: no pinned regions discovered";
                    "keyspace" => keyspace_id,
                    "reason" => reason,
                );
                continue;
            }

            for &region_id in region_ids {
                if kv.get_shard(region_id).is_some()
                    || self
                        .lazy_state
                        .in_flight_shard_loads
                        .contains_key(&region_id)
                {
                    continue;
                }
                to_schedule.push((keyspace_id, region_id));
            }
        }

        let scheduled_loads = to_schedule.len();
        for (keyspace_id, region_id) in to_schedule {
            info!("refresh_pinned_regions: schedule pinned shard load";
                "keyspace" => keyspace_id,
                "region" => region_id,
                "reason" => reason,
            );
            self.ensure_region_shard_load_scheduled(region_id);
        }

        info!("refresh_pinned_regions";
            "reason" => reason,
            "keyspaces" => meta_ranges.len(),
            "pinned" => total_pinned,
            "scheduled" => scheduled_loads,
            "takes" => ?Instant::now_coarse().saturating_duration_since(start_time),
        );
        Ok(())
    }

    pub(super) fn report_pinned_regions_metrics(&self) {
        if !self.config.lazy_load.lazy_load_shards {
            return;
        }

        let kv = self.merged_engine.get_kv();
        for &keyspace_id in self.keyspaces.keys() {
            let pinned = self
                .lazy_state
                .pinned_regions_by_keyspace
                .get(&keyspace_id)
                .map(|x| x.len())
                .unwrap_or(0);
            let loaded = self
                .lazy_state
                .pinned_regions_by_keyspace
                .get(&keyspace_id)
                .map(|x| {
                    x.iter()
                        .filter(|&&region_id| kv.get_shard(region_id).is_some())
                        .count()
                })
                .unwrap_or(0);
            let keyspace_id_str = keyspace_id.to_string();
            REP_PINNED_REGIONS
                .with_label_values(&[&keyspace_id_str])
                .set(pinned as i64);
            REP_PINNED_LOADED_REGIONS
                .with_label_values(&[&keyspace_id_str])
                .set(loaded as i64);
        }
    }
}
