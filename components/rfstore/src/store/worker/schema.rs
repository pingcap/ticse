// Copyright 2025 PingCAP, Inc.

use std::{
    collections::HashMap,
    fmt,
    fmt::{Display, Formatter},
    sync::Arc,
    time::Duration,
};

use kvengine::{
    STORAGE_CLASS_KEY, SchemaFileMeta, Shard, ShardMeta,
    metrics::{
        ENGINE_IA_TO_STANDARD_TRANSITION_REGION_FINISHED,
        ENGINE_IA_TO_STANDARD_TRANSITION_REGION_INFLIGHT,
        ENGINE_IA_TO_STANDARD_TRANSITION_REGION_PENDING,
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
    store::{Callback, CasualMessage, PeerMsg, PeerTag, RegionIdVer, StoreMsg},
};

pub enum SchemaTask {
    StorageClass {
        region: metapb::Region,
        schema_meta: SchemaFileMeta,
    },
    IaToStandardTransitionApplied {
        region_id: u64,
    },
    IaToStandardTransitionProposeFailed {
        region_id: u64,
    },
}

impl Display for SchemaTask {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            SchemaTask::StorageClass {
                ref region,
                ref schema_meta,
            } => {
                write!(
                    f,
                    "check schema of region {} schema_meta {:?}",
                    region.id, schema_meta
                )
            }
            SchemaTask::IaToStandardTransitionApplied { region_id } => {
                write!(
                    f,
                    "IA to Standard transition applied for region {region_id}"
                )
            }
            SchemaTask::IaToStandardTransitionProposeFailed { region_id } => {
                write!(
                    f,
                    "IA to Standard transition propose failed for region {region_id}"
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
    ia_to_standard_transiting_regions: HashMap<u64, IaToStandardTransitingRegion>,
    // Saved IA to Standard schema tasks skipped only because the per-store
    // transiting-region cap was full.
    ia_to_standard_pending_regions: HashMap<u64, IaToStandardPendingRegion>,
}

const STORAGE_CLASS_SYNC_WAIT_TIMEOUT: Duration = Duration::from_secs(10);
const IA_TO_STANDARD_TRANSITION_STUCK_CHECK_INTERVAL: Duration = Duration::from_secs(60);

struct IaToStandardTransitingRegion {
    tag: PeerTag,
    shard: Arc<Shard>,
    target_sc_spec: StorageClassSpec,
    schema_version: i64,
    can_transit_to_other_sc: bool,
    start_time: Instant,
    timeout: Duration,
}

struct IaToStandardPendingRegion {
    region: Region,
    schema_meta: SchemaFileMeta,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum UpdateStorageClassResult {
    Success,
    Timeout,
    Error,
    Stale,
}

impl UpdateStorageClassResult {
    fn as_str(self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::Timeout => "timeout",
            Self::Error => "error",
            Self::Stale => "stale",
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
            } => self.handle_storage_class(region, schema_meta),
            SchemaTask::IaToStandardTransitionApplied { region_id } => {
                self.handle_ia_to_standard_transition_applied(region_id)
            }
            SchemaTask::IaToStandardTransitionProposeFailed { region_id } => {
                self.handle_ia_to_standard_transition_propose_failed(region_id)
            }
        }
    }
}

impl RunnableWithTimer for SchemaRunner {
    fn on_timeout(&mut self) {
        self.check_ia_to_standard_transiting_regions();
    }

    fn get_interval(&self) -> Duration {
        IA_TO_STANDARD_TRANSITION_STUCK_CHECK_INTERVAL
    }
}

impl Drop for SchemaRunner {
    fn drop(&mut self) {
        ENGINE_IA_TO_STANDARD_TRANSITION_REGION_INFLIGHT
            .sub(self.ia_to_standard_transiting_regions.len() as i64);
        ENGINE_IA_TO_STANDARD_TRANSITION_REGION_PENDING
            .sub(self.ia_to_standard_pending_regions.len() as i64);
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
            ia_to_standard_transiting_regions: HashMap::default(),
            ia_to_standard_pending_regions: HashMap::default(),
        }
    }

    fn peer_tag(&self, region: &Region) -> PeerTag {
        let id_ver = RegionIdVer::from_region(region);
        PeerTag::new(self.store_id, id_ver)
    }

    fn handle_storage_class(&mut self, region: metapb::Region, schema_meta: SchemaFileMeta) {
        self.check_ia_to_standard_transiting_regions();
        if self.handle_storage_class_inner(region, schema_meta) {
            self.handle_ia_to_standard_pending_regions();
        }
    }

    fn handle_storage_class_inner(
        &mut self,
        region: metapb::Region,
        schema_meta: SchemaFileMeta,
    ) -> bool {
        // Return true when this run frees an IA to Standard transition slot,
        // so the caller can immediately move one pending region forward.
        let region_id = region.get_id();
        self.remove_ia_to_standard_pending_region(region_id);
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
                .ia_to_standard_transiting_regions
                .contains_key(&region_id)
            {
                // A timed-out IA to Standard proposal can still be applied
                // later. Do not let a newer schema task, including a reverse
                // Standard to IA task, advance checked_schema_ver until the old
                // proposal is observed or times out.
                debug!(
                    "{} handle storage class: skip, IA to Standard transition is unresolved",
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
                let is_ia_to_standard_transition =
                    is_ia_to_standard_transition_spec(&shard_sc_spec, &sc_spec);
                if is_ia_to_standard_transition {
                    let current = shard.get_storage_class_spec();
                    if current == sc_spec {
                        shard.set_checked_schema_ver(schema_version);
                        if can_transit_to_other_sc {
                            shard.set_last_transit_storage_class_instant_to_now();
                        }
                        info!("{} update shard storage class spec to {:?}", tag, shard.get_storage_class_spec(); "schema_version" => schema_version);
                        return false;
                    } else if !schema_file_is_matched_with_meta(
                        shard.get_schema_file().as_ref(),
                        &schema_meta,
                    ) || !is_ia_to_standard_transition_spec(&current, &sc_spec)
                    {
                        return false;
                    }
                    if let Some(transition_limiter) = self.kv.transition_limiter() {
                        let max_regions = transition_limiter.max_regions();
                        if self.ia_to_standard_transiting_regions.len() >= max_regions {
                            debug!(
                                "{} handle storage class: skip, transition limiter is full",
                                tag;
                                "max_regions" => max_regions,
                                "inflight_regions" => self.ia_to_standard_transiting_regions.len(),
                            );
                            self.add_ia_to_standard_pending_region(region_id, region, schema_meta);
                            return false;
                        }
                        self.add_ia_to_standard_transiting_region(
                            region_id,
                            IaToStandardTransitingRegion {
                                tag,
                                shard: shard.clone(),
                                target_sc_spec: sc_spec.clone(),
                                schema_version,
                                can_transit_to_other_sc,
                                start_time: Instant::now_coarse(),
                                timeout: transition_limiter.wait_timeout(),
                            },
                        );
                        // IA to Standard can spend a long time in remote file
                        // loading. Submit the proposal and let apply-side
                        // notification complete the transiting entry. The callback
                        // is only used to surface proposal errors such as region
                        // not found, so fake inflight slots do not wait for the
                        // stuck-timeout.
                        if !self.propose_ia_to_standard_transition(&tag, &shard, sc_spec) {
                            self.finish_ia_to_standard_transiting_region(
                                region_id,
                                UpdateStorageClassResult::Error,
                            );
                            return true;
                        }
                        return false;
                    }
                    debug!(
                        "{} handle storage class: transition limiter is disabled, use synchronous update",
                        tag
                    );
                }
                let update_result = self.update_storage_class(
                    &tag,
                    &shard,
                    sc_spec,
                    schema_version,
                    STORAGE_CLASS_SYNC_WAIT_TIMEOUT,
                );
                if update_result == UpdateStorageClassResult::Success {
                    shard.set_checked_schema_ver(schema_version);
                    if can_transit_to_other_sc {
                        // `update_storage_class` will reload the snap and set the files to target
                        // storage class.
                        shard.set_last_transit_storage_class_instant_to_now();
                    }
                    info!("{} update shard storage class spec to {:?}", tag, shard.get_storage_class_spec(); "schema_version" => schema_version);
                    return false;
                }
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

    fn propose_ia_to_standard_transition(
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
                "{} update storage class: IA to Standard propose failed",
                tag;
                "region_id" => region_id,
                "err" => ?err,
            );
            let task = SchemaTask::IaToStandardTransitionProposeFailed { region_id };
            if let Err(schedule_err) = schema_scheduler.schedule_force(task) {
                warn!(
                    "{} update storage class: failed to schedule IA to Standard propose failure",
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
            source: "schema".into(),
        };
        self.router.send(shard.id, PeerMsg::CasualMessage(msg));
    }

    fn update_storage_class(
        &self,
        tag: &PeerTag,
        shard: &Shard,
        spec: StorageClassSpec,
        schema_version: i64,
        timeout: Duration,
    ) -> UpdateStorageClassResult {
        info!("{} update storage class", tag; "spec" => ?spec, "schema_ver" => schema_version);
        let mut cs = kvengine::new_change_set(shard.id, shard.ver);
        cs.set_property_key(STORAGE_CLASS_KEY.to_string());
        cs.set_property_value(spec.marshal());
        let (tx, rx) = tikv_util::mpsc::bounded(1);
        let cb = Callback::write(Box::new(move |res| {
            let _ = tx.send(res);
        }));
        let msg = StoreMsg::GenerateEngineChangeSet(cs, cb);
        if let Err(e) = self.router.store_sender.send(msg) {
            error!("{} update storage class: send failed: {:?}", tag, e);
            return UpdateStorageClassResult::Error;
        }
        let begin = Instant::now_coarse();
        // This synchronous path is kept for non IA-to-Standard transitions.
        // IA-to-Standard submits the proposal and finishes from async
        // callback/apply notifications instead.
        let Ok(res) = rx.recv_timeout(timeout) else {
            warn!("{} update storage class: wait for propose timeout", tag);
            return UpdateStorageClassResult::Timeout;
        };
        if res.response.get_header().has_error() {
            let err = res.response.get_header().get_error();
            warn!("{} update storage class: propose failed: {:?}", tag, err);
            return UpdateStorageClassResult::Error;
        }

        // Check whether schema version & storage class is matched.
        // Note that callback with success does not mean the schema version is updated.
        // Changesets are applied async.
        loop {
            if let Some(schema_file) = shard.get_schema_file() {
                if schema_version != schema_file.get_version() {
                    // If the schema version changes, recheck.
                    return UpdateStorageClassResult::Stale;
                }
            }
            let current = shard.get_storage_class_spec();
            if current == spec {
                return UpdateStorageClassResult::Success;
            }
            if begin.saturating_elapsed() < timeout {
                std::thread::sleep(Duration::from_millis(100));
                continue;
            }

            warn!("{} update storage class: wait for storage class updated timeout", tag;
                    "current" => ?current, "expect" => ?spec);
            break UpdateStorageClassResult::Timeout;
        }
    }

    fn add_ia_to_standard_transiting_region(
        &mut self,
        region_id: u64,
        region: IaToStandardTransitingRegion,
    ) {
        let old = self
            .ia_to_standard_transiting_regions
            .insert(region_id, region);
        debug_assert!(old.is_none());
        if old.is_none() {
            ENGINE_IA_TO_STANDARD_TRANSITION_REGION_INFLIGHT.inc();
        }
    }

    fn remove_ia_to_standard_transiting_region(
        &mut self,
        region_id: u64,
    ) -> Option<IaToStandardTransitingRegion> {
        let region = self.ia_to_standard_transiting_regions.remove(&region_id);
        if region.is_some() {
            ENGINE_IA_TO_STANDARD_TRANSITION_REGION_INFLIGHT.dec();
        }
        region
    }

    fn add_ia_to_standard_pending_region(
        &mut self,
        region_id: u64,
        region: Region,
        schema_meta: SchemaFileMeta,
    ) {
        let old = self.ia_to_standard_pending_regions.insert(
            region_id,
            IaToStandardPendingRegion {
                region,
                schema_meta,
            },
        );
        if old.is_none() {
            ENGINE_IA_TO_STANDARD_TRANSITION_REGION_PENDING.inc();
        }
    }

    fn remove_ia_to_standard_pending_region(
        &mut self,
        region_id: u64,
    ) -> Option<IaToStandardPendingRegion> {
        let region = self.ia_to_standard_pending_regions.remove(&region_id);
        if region.is_some() {
            ENGINE_IA_TO_STANDARD_TRANSITION_REGION_PENDING.dec();
        }
        region
    }

    fn check_ia_to_standard_transiting_regions(&mut self) {
        let finished_regions = self
            .ia_to_standard_transiting_regions
            .keys()
            .copied()
            .filter_map(|region_id| {
                self.check_ia_to_standard_transiting_region(region_id)
                    .map(|result| (region_id, result))
            })
            .collect::<Vec<_>>();
        for (region_id, result) in finished_regions {
            self.finish_ia_to_standard_transiting_region(region_id, result);
        }
        self.handle_ia_to_standard_pending_regions();
    }

    fn handle_ia_to_standard_transition_applied(&mut self, region_id: u64) {
        let Some(result) = self.check_ia_to_standard_transiting_region(region_id) else {
            debug!(
                "ignore IA to Standard transition applied notification";
                "region_id" => region_id,
            );
            return;
        };
        self.finish_ia_to_standard_transiting_region(region_id, result);
        self.handle_ia_to_standard_pending_regions();
    }

    fn handle_ia_to_standard_transition_propose_failed(&mut self, region_id: u64) {
        if !self
            .ia_to_standard_transiting_regions
            .contains_key(&region_id)
        {
            debug!(
                "ignore IA to Standard transition propose failure notification";
                "region_id" => region_id,
            );
            return;
        }
        let result = self
            .check_ia_to_standard_transiting_region(region_id)
            .unwrap_or(UpdateStorageClassResult::Error);
        self.finish_ia_to_standard_transiting_region(region_id, result);
        self.handle_ia_to_standard_pending_regions();
    }

    fn handle_ia_to_standard_pending_regions(&mut self) {
        loop {
            let Some(transition_limiter) = self.kv.transition_limiter() else {
                return;
            };
            let max_regions = transition_limiter.max_regions();
            if self.ia_to_standard_transiting_regions.len() >= max_regions {
                return;
            }
            let Some(region_id) = self.ia_to_standard_pending_regions.keys().next().copied() else {
                return;
            };
            let Some(pending_region) = self.remove_ia_to_standard_pending_region(region_id) else {
                continue;
            };
            // Pending regions are real skipped schema tasks, not only a metric.
            // Once a transition slot is free, run the saved task immediately so
            // progress does not wait for the peer split-check tick to schedule
            // the same region again.
            self.handle_storage_class_inner(pending_region.region, pending_region.schema_meta);
        }
    }

    fn check_ia_to_standard_transiting_region(
        &self,
        region_id: u64,
    ) -> Option<UpdateStorageClassResult> {
        let region = self.ia_to_standard_transiting_regions.get(&region_id)?;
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

    fn finish_ia_to_standard_transiting_region(
        &mut self,
        region_id: u64,
        result: UpdateStorageClassResult,
    ) {
        let Some(region) = self.remove_ia_to_standard_transiting_region(region_id) else {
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
        } else if result == UpdateStorageClassResult::Stale {
            debug!(
                "{} update storage class: stop tracking transition, schema is stale",
                region.tag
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
        ENGINE_IA_TO_STANDARD_TRANSITION_REGION_FINISHED
            .with_label_values(&[result.as_str()])
            .inc();
    }
}

fn is_ia_to_standard_transition_spec(
    current: &StorageClassSpec,
    target: &StorageClassSpec,
) -> bool {
    current.can_be_ia() && !target.can_be_ia()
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
