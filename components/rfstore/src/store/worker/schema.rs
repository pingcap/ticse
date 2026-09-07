// Copyright 2025 PingCAP, Inc.

use std::{
    collections::HashMap,
    fmt,
    fmt::{Display, Formatter},
    sync::Arc,
    time::Duration,
};

use kvengine::{
    STORAGE_CLASS_KEY, SchemaFileMeta, Shard, ShardMeta, StorageClassTransitionGuard,
    metrics::{
        ENGINE_STORAGE_CLASS_TRANSITION_REGION_FINISHED,
        ENGINE_STORAGE_CLASS_TRANSITION_REGION_INFLIGHT,
        ENGINE_STORAGE_CLASS_TRANSITION_REGION_PENDING,
    },
    table::{BoundedDataSet, OwnedInnerKey, schema_file::SchemaFile},
};
use kvproto::{metapb, metapb::Region};
use schema::schema::StorageClassSpec;
use tikv_util::{
    Either,
    codec::bytes::encode_bytes,
    debug, error, info,
    time::Instant,
    warn,
    worker::{Runnable, RunnableWithTimer, Scheduler},
};

use crate::{
    RaftRouter,
    store::{Callback, CasualMessage, PeerMsg, PeerTag, RegionIdVer, SplitSource, StoreMsg},
};

pub enum SchemaTask {
    StorageClass {
        region: metapb::Region,
        schema_meta: SchemaFileMeta,
        transition_guard: StorageClassTransitionGuard,
    },
    StorageClassTransitionApplied {
        region_id: u64,
    },
    StorageClassTransitionProposeFailed {
        region_id: u64,
    },
}

impl Display for SchemaTask {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            SchemaTask::StorageClass {
                ref region,
                ref schema_meta,
                ..
            } => {
                write!(
                    f,
                    "check schema of region {} schema_meta {:?}",
                    region.id, schema_meta
                )
            }
            SchemaTask::StorageClassTransitionApplied { region_id } => {
                write!(f, "storage class transition applied for region {region_id}")
            }
            SchemaTask::StorageClassTransitionProposeFailed { region_id } => {
                write!(
                    f,
                    "storage class transition propose failed for region {region_id}"
                )
            }
        }
    }
}

pub struct SchemaRunner {
    store_id: u64,
    kv: kvengine::Engine,
    router: RaftRouter,
    schema_scheduler: Scheduler<SchemaTask>,
    storage_class_transiting_regions: HashMap<u64, StorageClassTransitingRegion>,
    // Saved storage-class schema tasks skipped only because the per-store
    // transiting-region cap was full.
    storage_class_pending_regions: HashMap<u64, StorageClassPendingRegion>,
}

const STORAGE_CLASS_TRANSITION_STUCK_CHECK_INTERVAL: Duration = Duration::from_secs(60);

struct StorageClassTransitingRegion {
    tag: PeerTag,
    shard: Arc<Shard>,
    _transition_guard: StorageClassTransitionGuard,
    target_sc_spec: StorageClassSpec,
    schema_version: i64,
    can_transit_to_other_sc: bool,
    start_time: Instant,
    timeout: Duration,
}

struct StorageClassPendingRegion {
    region: Region,
    schema_meta: SchemaFileMeta,
    _transition_guard: StorageClassTransitionGuard,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum UpdateStorageClassResult {
    Success,
    Timeout,
    Error,
}

impl UpdateStorageClassResult {
    fn as_str(self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::Timeout => "timeout",
            Self::Error => "error",
        }
    }
}

impl Runnable for SchemaRunner {
    type Task = SchemaTask;
    fn run(&mut self, task: SchemaTask) {
        match task {
            SchemaTask::StorageClass {
                region,
                schema_meta,
                transition_guard,
            } => {
                self.handle_storage_class(region, schema_meta);
                // Retain queued-task ownership until pending or transiting work
                // has acquired its own guard.
                drop(transition_guard);
            }
            SchemaTask::StorageClassTransitionApplied { region_id } => {
                self.handle_storage_class_transition_applied(region_id)
            }
            SchemaTask::StorageClassTransitionProposeFailed { region_id } => {
                self.handle_storage_class_transition_propose_failed(region_id)
            }
        }
    }
}

impl RunnableWithTimer for SchemaRunner {
    fn on_timeout(&mut self) {
        self.check_storage_class_transiting_regions();
    }

    fn get_interval(&self) -> Duration {
        STORAGE_CLASS_TRANSITION_STUCK_CHECK_INTERVAL
    }
}

impl Drop for SchemaRunner {
    fn drop(&mut self) {
        ENGINE_STORAGE_CLASS_TRANSITION_REGION_INFLIGHT
            .sub(self.storage_class_transiting_regions.len() as i64);
        ENGINE_STORAGE_CLASS_TRANSITION_REGION_PENDING
            .sub(self.storage_class_pending_regions.len() as i64);
    }
}

impl SchemaRunner {
    pub fn new(
        store_id: u64,
        kv: kvengine::Engine,
        router: RaftRouter,
        schema_scheduler: Scheduler<SchemaTask>,
    ) -> Self {
        Self {
            store_id,
            kv,
            router,
            schema_scheduler,
            storage_class_transiting_regions: HashMap::default(),
            storage_class_pending_regions: HashMap::default(),
        }
    }

    fn peer_tag(&self, region: &Region) -> PeerTag {
        let id_ver = RegionIdVer::from_region(region);
        PeerTag::new(self.store_id, id_ver)
    }

    fn handle_storage_class(&mut self, region: metapb::Region, schema_meta: SchemaFileMeta) {
        self.check_storage_class_transiting_regions();
        if self.handle_storage_class_inner(region, schema_meta) {
            self.handle_storage_class_pending_regions();
        }
    }

    fn handle_storage_class_inner(
        &mut self,
        region: metapb::Region,
        schema_meta: SchemaFileMeta,
    ) -> bool {
        // Return true when this run frees a storage-class transition slot,
        // so the caller can immediately move one pending region forward.
        let region_id = region.get_id();
        let _pending_region = self.remove_storage_class_pending_region(region_id);
        let tag = self.peer_tag(&region);
        if let Ok(shard) = self
            .kv
            .get_shard_with_ver(region_id, region.get_region_epoch().version)
        {
            let schema_file = shard.get_schema_file();
            let schema_file_id = schema_file.as_ref().map(|x| x.get_file_id());
            if !schema_file_is_matched_with_meta(schema_file.as_ref(), &schema_meta) {
                debug!("{} handle storage class: skip, schema file is changed", tag;
                    "schema_meta" => ?schema_meta, "schema_file" => ?schema_file_id);
                return false;
            }
            if self
                .storage_class_transiting_regions
                .contains_key(&region_id)
            {
                // A timed-out storage-class transition proposal can still be
                // applied later. Do not let a newer schema task advance
                // checked_schema_ver until the old proposal is observed or
                // times out.
                debug!(
                    "{} handle storage class: skip, storage class transition is unresolved",
                    tag
                );
                return false;
            }
            if shard_is_matched_with_schema(shard.as_ref(), &schema_meta) {
                debug!("{} handle storage class: skip, shard is up-to-date", tag;
                    "schema_meta" => ?schema_meta, "checked_ver" => shard.get_checked_schema_ver());
                return false;
            }

            let schema_version = schema_file.as_ref().map_or(0, |x| x.get_version());
            let shard_sc_spec = shard.get_storage_class_spec();
            let mut expect_sc_spec: Option<StorageClassSpec> = None;
            if let Some(schema_file) = schema_file {
                let overlapped = schema_file.overlap_storage_class_tables(shard.range.data_bound());
                info!("{} handle storage class", tag; "schema_version" => schema_version, "overlapped" => ?overlapped);
                match overlapped {
                    Either::Left(table_id) => {
                        // The table fully covers the region.
                        let schema = schema_file.get_table(table_id).unwrap();
                        if &shard_sc_spec != schema.get_storage_class_spec() {
                            expect_sc_spec = Some(schema.get_storage_class_spec().clone());
                        }
                    }
                    Either::Right(table_inner_keys) => {
                        if !table_inner_keys.is_empty() {
                            // The overlapped keys of tables require exclusive region.
                            self.split_regions_for_tables(&tag, &shard, &region, &table_inner_keys);
                            return false;
                        } else if shard_sc_spec.is_specified() {
                            // No table with specified storage class covers this region.
                            expect_sc_spec = Some(StorageClassSpec::default());
                        }
                    }
                }
            } else if shard_sc_spec.is_specified() {
                expect_sc_spec = Some(StorageClassSpec::default());
            }

            if let Some(sc_spec) = expect_sc_spec {
                let can_transit_to_other_sc = sc_spec.can_transit_to_other_sc();
                let current = shard.get_storage_class_spec();
                if current == sc_spec {
                    shard.set_checked_schema_ver(schema_version);
                    if can_transit_to_other_sc {
                        shard.set_last_transit_storage_class_instant_to_now();
                    }
                    info!("{} update shard storage class spec to {:?}", tag, shard.get_storage_class_spec(); "schema_version" => schema_version);
                    return false;
                }
                if !schema_file_is_matched_with_meta(shard.get_schema_file().as_ref(), &schema_meta)
                {
                    return false;
                }
                let transition_limiter = self.kv.transition_limiter();
                let max_regions = transition_limiter.max_regions();
                if self.storage_class_transiting_regions.len() >= max_regions {
                    debug!(
                        "{} handle storage class: skip, transition limiter is full",
                        tag;
                        "max_regions" => max_regions,
                        "inflight_regions" => self.storage_class_transiting_regions.len(),
                    );
                    self.add_storage_class_pending_region(
                        region_id,
                        region,
                        schema_meta,
                        shard.track_storage_class_transition(),
                    );
                    return false;
                }
                self.add_storage_class_transiting_region(
                    region_id,
                    StorageClassTransitingRegion {
                        tag,
                        shard: shard.clone(),
                        _transition_guard: shard.track_storage_class_transition(),
                        target_sc_spec: sc_spec.clone(),
                        schema_version,
                        can_transit_to_other_sc,
                        start_time: Instant::now_coarse(),
                        timeout: transition_limiter.wait_timeout(),
                    },
                );
                // Storage-class transitions can spend a long time in file
                // materialization. Submit the proposal and let apply-side
                // notification complete the transiting entry. The callback is
                // only used to surface proposal errors such as region not
                // found, so fake inflight slots do not wait for the stuck
                // timeout.
                if !self.propose_storage_class_transition(&tag, &shard, sc_spec) {
                    self.finish_storage_class_transiting_region(
                        region_id,
                        UpdateStorageClassResult::Error,
                    );
                    return true;
                }
                return false;
            } else {
                debug!("{} handle storage class: skip, no need to update", tag;
                    "schema_meta" => ?schema_meta, "schema_version" => schema_version, "shard.sc_spec" => ?shard_sc_spec);
                shard.set_checked_schema_ver(schema_version);
            }
        } else {
            info!("{} handle storage class: skip, shard not found/match", tag;
                "region" => ?region, "schema_meta" => ?schema_meta);
        }
        false
    }

    fn propose_storage_class_transition(
        &self,
        tag: &PeerTag,
        shard: &Shard,
        spec: StorageClassSpec,
    ) -> bool {
        info!("{} update storage class", tag; "spec" => ?spec);
        let mut cs = kvengine::new_change_set(shard.id, shard.ver);
        cs.set_property_key(STORAGE_CLASS_KEY.to_string());
        cs.set_property_value(spec.marshal());
        let region_id = shard.id;
        let tag = *tag;
        let schema_scheduler = self.schema_scheduler.clone();
        let cb = Callback::write(Box::new(move |res| {
            if !res.response.get_header().has_error() {
                return;
            }
            let err = res.response.get_header().get_error();
            warn!(
                "{} update storage class: propose failed",
                tag;
                "region_id" => region_id,
                "err" => ?err,
            );
            let task = SchemaTask::StorageClassTransitionProposeFailed { region_id };
            if let Err(schedule_err) = schema_scheduler.schedule_force(task) {
                warn!(
                    "{} update storage class: failed to schedule transition propose failure",
                    tag;
                    "region_id" => region_id,
                    "err" => ?schedule_err,
                );
            }
        }));
        let msg = StoreMsg::GenerateEngineChangeSet(cs, cb);
        if let Err(e) = self.router.store_sender.send(msg) {
            error!("{} update storage class: send failed: {:?}", tag, e);
            return false;
        }
        true
    }

    fn split_regions_for_tables(
        &self,
        tag: &PeerTag,
        shard: &Shard,
        region: &metapb::Region,
        table_inner_keys: &[OwnedInnerKey],
    ) {
        info!(
            "{} handle storage class: schedule ask split", tag;
            "table_keys" => ?table_inner_keys,
        );
        let split_keys = table_inner_keys
            .iter()
            .map(|inner_key| encode_bytes(&shard.to_outer_key(inner_key.as_ref())))
            .collect::<Vec<_>>();
        let msg = CasualMessage::SplitRegion {
            region_epoch: region.get_region_epoch().clone(),
            split_keys,
            callback: Callback::None,
            source: SplitSource::Schema,
        };
        self.router.send(shard.id, PeerMsg::CasualMessage(msg));
    }

    fn add_storage_class_transiting_region(
        &mut self,
        region_id: u64,
        region: StorageClassTransitingRegion,
    ) {
        let old = self
            .storage_class_transiting_regions
            .insert(region_id, region);
        debug_assert!(old.is_none());
        if old.is_none() {
            ENGINE_STORAGE_CLASS_TRANSITION_REGION_INFLIGHT.inc();
        }
    }

    fn remove_storage_class_transiting_region(
        &mut self,
        region_id: u64,
    ) -> Option<StorageClassTransitingRegion> {
        let region = self.storage_class_transiting_regions.remove(&region_id);
        if region.is_some() {
            ENGINE_STORAGE_CLASS_TRANSITION_REGION_INFLIGHT.dec();
        }
        region
    }

    fn add_storage_class_pending_region(
        &mut self,
        region_id: u64,
        region: Region,
        schema_meta: SchemaFileMeta,
        transition_guard: StorageClassTransitionGuard,
    ) {
        let old = self.storage_class_pending_regions.insert(
            region_id,
            StorageClassPendingRegion {
                region,
                schema_meta,
                _transition_guard: transition_guard,
            },
        );
        if old.is_none() {
            ENGINE_STORAGE_CLASS_TRANSITION_REGION_PENDING.inc();
        }
    }

    fn remove_storage_class_pending_region(
        &mut self,
        region_id: u64,
    ) -> Option<StorageClassPendingRegion> {
        let region = self.storage_class_pending_regions.remove(&region_id);
        if region.is_some() {
            ENGINE_STORAGE_CLASS_TRANSITION_REGION_PENDING.dec();
        }
        region
    }

    fn check_storage_class_transiting_regions(&mut self) {
        let finished_regions = self
            .storage_class_transiting_regions
            .keys()
            .copied()
            .filter_map(|region_id| {
                self.check_storage_class_transiting_region(region_id)
                    .map(|result| (region_id, result))
            })
            .collect::<Vec<_>>();
        for (region_id, result) in finished_regions {
            self.finish_storage_class_transiting_region(region_id, result);
        }
        self.handle_storage_class_pending_regions();
    }

    fn handle_storage_class_transition_applied(&mut self, region_id: u64) {
        let Some(result) = self.check_storage_class_transiting_region(region_id) else {
            debug!(
                "ignore storage class transition applied notification";
                "region_id" => region_id,
            );
            return;
        };
        self.finish_storage_class_transiting_region(region_id, result);
        self.handle_storage_class_pending_regions();
    }

    fn handle_storage_class_transition_propose_failed(&mut self, region_id: u64) {
        if !self
            .storage_class_transiting_regions
            .contains_key(&region_id)
        {
            debug!(
                "ignore storage class transition propose failure notification";
                "region_id" => region_id,
            );
            return;
        }
        let result = self
            .check_storage_class_transiting_region(region_id)
            .unwrap_or(UpdateStorageClassResult::Error);
        self.finish_storage_class_transiting_region(region_id, result);
        self.handle_storage_class_pending_regions();
    }

    fn handle_storage_class_pending_regions(&mut self) {
        loop {
            let transition_limiter = self.kv.transition_limiter();
            let max_regions = transition_limiter.max_regions();
            if self.storage_class_transiting_regions.len() >= max_regions {
                return;
            }
            let Some(region_id) = self.storage_class_pending_regions.keys().next().copied() else {
                return;
            };
            let Some(pending_region) = self.remove_storage_class_pending_region(region_id) else {
                continue;
            };
            // Pending regions are real skipped schema tasks, not only a metric.
            // Once a transition slot is free, run the saved task immediately so
            // progress does not wait for the peer split-check tick to schedule
            // the same region again.
            let StorageClassPendingRegion {
                region,
                schema_meta,
                _transition_guard: transition_guard,
            } = pending_region;
            self.handle_storage_class_inner(region, schema_meta);
            drop(transition_guard);
        }
    }

    fn check_storage_class_transiting_region(
        &self,
        region_id: u64,
    ) -> Option<UpdateStorageClassResult> {
        let region = self.storage_class_transiting_regions.get(&region_id)?;
        let current = region.shard.get_storage_class_spec();
        if current == region.target_sc_spec {
            return Some(UpdateStorageClassResult::Success);
        }
        // A newer schema version does not prove this transition is harmless:
        // the old raft proposal may still late-apply. Keep the region
        // protected until the target spec is observed or the configured wait
        // timeout expires.
        if region.start_time.saturating_elapsed() >= region.timeout {
            return Some(UpdateStorageClassResult::Timeout);
        }
        None
    }

    fn finish_storage_class_transiting_region(
        &mut self,
        region_id: u64,
        result: UpdateStorageClassResult,
    ) {
        let Some(region) = self.remove_storage_class_transiting_region(region_id) else {
            return;
        };
        if result == UpdateStorageClassResult::Success {
            region.shard.set_checked_schema_ver(region.schema_version);
            if region.can_transit_to_other_sc {
                region.shard.set_last_transit_storage_class_instant_to_now();
            }
            info!("{} update storage class: observed target spec", region.tag;
                "spec" => ?region.target_sc_spec,
                "schema_version" => region.schema_version,
            );
        } else if result == UpdateStorageClassResult::Timeout {
            warn!("{} update storage class: stop tracking transition after timeout", region.tag;
                "spec" => ?region.target_sc_spec,
                "schema_version" => region.schema_version,
            );
        } else if result == UpdateStorageClassResult::Error {
            warn!("{} update storage class: stop tracking transition after propose error", region.tag;
                "spec" => ?region.target_sc_spec,
                "schema_version" => region.schema_version,
            );
        }
        ENGINE_STORAGE_CLASS_TRANSITION_REGION_FINISHED
            .with_label_values(&[result.as_str()])
            .inc();
    }
}

pub(crate) fn schema_file_is_matched_with_meta(
    schema_file: Option<&SchemaFile>,
    schema_meta: &SchemaFileMeta,
) -> bool {
    match (schema_meta.is_valid(), schema_file) {
        (false, None) => true,
        (true, Some(schema_file)) => schema_meta.file_ver() == schema_file.get_version(),
        _ => false,
    }
}

pub(crate) fn shard_is_matched_with_meta(shard: &Shard, shard_meta: &ShardMeta) -> bool {
    let schema_meta = &shard_meta.schema;
    if schema_meta.is_valid() {
        shard.get_checked_schema_ver() >= schema_meta.file_ver()
    } else {
        !shard_meta.get_storage_class_spec().is_specified()
    }
}

pub(crate) fn shard_is_matched_with_schema(shard: &Shard, schema_meta: &SchemaFileMeta) -> bool {
    if schema_meta.is_valid() {
        shard.get_checked_schema_ver() >= schema_meta.file_ver()
    } else {
        !shard.get_storage_class_spec().is_specified()
    }
}

#[cfg(test)]
mod tests {
    use kvengine::test_engine::{KEYSPACE_ID, new_test_engine_api_v2};
    use kvproto::raft_cmdpb::RaftCmdResponse;
    use schema::schema::StorageClass;
    use tikv_util::worker::dummy_scheduler;

    use super::*;
    use crate::raft_router_peer_channel;

    #[test]
    fn test_storage_class_status_waits_for_schema_work_to_finish() {
        let (engine, _) = new_test_engine_api_v2();
        let shard = engine.get_shard(1).unwrap();
        let (peer_sender, _peer_receiver) = raft_router_peer_channel(0);
        let (store_sender, store_receiver) = tikv_util::mpsc::unbounded();
        let (scheduler, mut receiver) = dummy_scheduler();
        let mut runner = SchemaRunner::new(
            1,
            engine.engine.clone(),
            RaftRouter::new(peer_sender, store_sender),
            scheduler.clone(),
        );
        let mut region = Region::default();
        region.set_id(shard.id);
        region.mut_region_epoch().set_version(shard.ver);
        let new_task = || SchemaTask::StorageClass {
            region: region.clone(),
            schema_meta: SchemaFileMeta::default(),
            transition_guard: shard.track_storage_class_transition(),
        };
        let status = |target| {
            let status =
                engine.collect_storage_class_status(KEYSPACE_ID, 42, target, vec![shard.id]);
            assert_eq!(status.total, 1);
            status.ready
        };
        let next_proposal = || {
            let StoreMsg::GenerateEngineChangeSet(cs, cb) = store_receiver.try_recv().unwrap()
            else {
                panic!("expected a storage-class change set");
            };
            (cs, cb)
        };

        // Queued work blocks an otherwise matching tier until the worker runs it.
        assert_eq!(status(StorageClass::Standard), 1);
        scheduler.schedule(new_task()).unwrap();
        assert_eq!(status(StorageClass::Standard), 0);
        runner.run(
            receiver
                .recv_timeout(Duration::from_secs(1))
                .unwrap()
                .unwrap(),
        );
        assert_eq!(status(StorageClass::Standard), 1);

        // Starting a conversion transfers ownership from the task to the region.
        shard.set_property(
            STORAGE_CLASS_KEY,
            &StorageClassSpec::from(StorageClass::Ia).marshal(),
        );
        runner.run(new_task());
        let (cs, cb) = next_proposal();
        cb.invoke_with_response(RaftCmdResponse::default());
        assert_eq!(status(StorageClass::Ia), 0);
        runner.run(new_task());
        assert_eq!(status(StorageClass::Ia), 0);
        store_receiver.try_recv().unwrap_err();

        // Applying the target releases readiness only after completion is observed.
        shard.set_property(cs.get_property_key(), cs.get_property_value());
        assert_eq!(status(StorageClass::Standard), 0);
        runner.run(SchemaTask::StorageClassTransitionApplied {
            region_id: shard.id,
        });
        assert_eq!(status(StorageClass::Standard), 1);

        // Proposal failures release the region after the worker handles the error.
        shard.set_property(
            STORAGE_CLASS_KEY,
            &StorageClassSpec::from(StorageClass::Ia).marshal(),
        );
        runner.run(new_task());
        let (_, cb) = next_proposal();
        let mut response = RaftCmdResponse::default();
        response
            .mut_header()
            .mut_error()
            .set_message("proposal rejected".to_owned());
        cb.invoke_with_response(response);
        assert_eq!(status(StorageClass::Ia), 0);
        runner.run(
            receiver
                .recv_timeout(Duration::from_secs(1))
                .unwrap()
                .unwrap(),
        );
        assert_eq!(status(StorageClass::Ia), 1);

        // The existing stuck-transition timeout also releases its ownership.
        runner.run(new_task());
        let (_, cb) = next_proposal();
        cb.invoke_with_response(RaftCmdResponse::default());
        runner
            .storage_class_transiting_regions
            .get_mut(&shard.id)
            .unwrap()
            .timeout = Duration::ZERO;
        runner.on_timeout();
        assert_eq!(status(StorageClass::Ia), 1);
    }
}
