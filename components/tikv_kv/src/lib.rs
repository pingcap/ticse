// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.
//! There are multiple [`Engine`](kv::Engine) implementations,
//! [`RaftKv`](crate::server::raftkv::RaftKv) is used by the
//! [`Server`](crate::server::Server). [`BTreeEngine`](BTreeEngine) is used for
//! lightweight logic tests.

#![feature(min_specialization)]
#![feature(type_alias_impl_trait)]
#![feature(impl_trait_in_assoc_type)]
#![feature(associated_type_defaults)]

#[macro_use(fail_point)]
extern crate fail;
#[macro_use]
extern crate tikv_util;

mod btree_engine;
mod cursor;
pub mod metrics;
mod mock_engine;
mod raft_extension;
mod rfstore_impls;
mod stats;

use std::{
    cell::UnsafeCell,
    error,
    num::NonZeroU64,
    ptr, result,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use collections::HashMap;
use concurrency_manager::TrackedBackupTs;
use engine_traits::{CF_DEFAULT, CF_LOCK, CfName, IterOptions, ReadOptions};
use error_code::{self, ErrorCode, ErrorCodeExt};
use futures::{compat::Future01CompatExt, prelude::*};
use into_other::IntoOther;
use kvenginepb::TxnFileRef;
use kvproto::{
    errorpb::Error as ErrorHeader,
    kvrpcpb::{Context, DiskFullOpt, ExtraOp as TxnExtraOp, KeyRange},
    metapb::{Peer, RegionEpoch},
    raft_cmdpb,
};
use lazy_static::lazy_static;
use pd_client::BucketMeta;
use raftstore::store::{PessimisticLockPair, TxnExt};
use thiserror::Error;
use tikv_util::{
    deadline::Deadline,
    time::{ThreadReadId, monotonic_coarse_now, timespec_to_ns},
    timer::GLOBAL_TIMER_HANDLE,
};
pub use tracker::TrackerToken;
use tracker::with_tls_tracker;
use txn_types::{Key, PessimisticLock, ReqType, TimeStamp, TxnExtra, Value};

pub use self::{
    btree_engine::{BTreeEngine, BTreeEngineIterator, BTreeEngineSnapshot},
    cursor::{Cursor, CursorBuilder},
    mock_engine::{ExpectedWrite, MockEngine, MockEngineBuilder},
    raft_extension::{FakeExtension, RaftExtension},
    stats::{
        CfStatistics, FlowStatistics, FlowStatsReporter, RAW_VALUE_TOMBSTONE, StageLatencyStats,
        Statistics, StatisticsSummary,
    },
};

// Global probe for old_value testing: enables capture + collects results for
// inspection
pub static PROBE_OLD_VALUES_IN_TEST: AtomicBool = AtomicBool::new(false);

lazy_static! {
    static ref OLD_VALUES_PROBE_CACHE: Arc<Mutex<HashMap<Vec<u8>, Option<Vec<u8>>>>> =
        Arc::new(Mutex::new(HashMap::default()));
}

// Probe utilities for tests
pub fn get_captured_old_value(key: &[u8]) -> Option<Option<Vec<u8>>> {
    OLD_VALUES_PROBE_CACHE.lock().unwrap().get(key).cloned()
}

pub fn clear_old_values_probe_cache() {
    OLD_VALUES_PROBE_CACHE.lock().unwrap().clear();
}

pub fn populate_old_values_probe_cache(
    old_values: &txn_types::OldValues,
    _mutation_keys: &[Vec<u8>],
) {
    if !PROBE_OLD_VALUES_IN_TEST.load(Ordering::Relaxed) {
        return;
    }

    let mut cache = OLD_VALUES_PROBE_CACHE.lock().unwrap();

    // Populate from actual captured old_values
    for (key, (old_value, _mutation_type)) in old_values.iter() {
        if let Ok(raw_key) = key.to_raw() {
            let old_value_bytes = old_value.clone().finalized();
            cache.insert(raw_key, old_value_bytes);
        }
    }
}

pub const SEEK_BOUND: u64 = 8;
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(5);
const TXN_FILE_WRITE_BYTES_DISCOUNT: usize = 2; // 1/2 of the write bytes is counted for flow control.

#[inline]
fn diagnostic_now_ns() -> u64 {
    timespec_to_ns(monotonic_coarse_now()).max(1)
}

/// Fixed-cardinality timing state used to correlate one non-txn-file Prewrite.
///
/// The state records only phase durations. It carries no key, transaction,
/// Region, or request identifier and publishes nothing by itself.
#[derive(Debug)]
pub struct PrewriteCommandDiagnostic {
    started_at_ns: u64,
    latch_wait_started_at_ns: AtomicU64,
    latch_wait_finished_at_ns: AtomicU64,
    scheduler_submitted_at_ns: AtomicU64,
    scheduler_first_poll_wait_ns: AtomicU64,
    snapshot_started_at_ns: AtomicU64,
    snapshot_core_ns: AtomicU64,
    snapshot_callback_at_ns: AtomicU64,
    snapshot_callback_to_poll_ns: AtomicU64,
    async_write_started_at_ns: AtomicU64,
    async_write_engine_ns: AtomicU64,
    write_finished_at_ns: AtomicU64,
    write_finished_to_poll_ns: AtomicU64,
    finished: AtomicBool,
}

/// Completed timings for one observed non-txn-file Prewrite.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PrewriteCommandDiagnosticSnapshot {
    /// Time from scheduler admission through terminal completion.
    pub full_command: Duration,
    /// Time spent waiting to acquire scheduler latches.
    pub latch_wait: Duration,
    /// Time from scheduler-pool submission to the first poll.
    pub scheduler_first_poll_wait: Duration,
    /// Time inside snapshot acquisition through result notification.
    pub snapshot_core: Duration,
    /// Time from snapshot result notification to the consuming scheduler poll.
    pub snapshot_callback_to_scheduler_poll: Duration,
    /// Time from async-write invocation through `Finished` notification.
    pub async_write_engine: Duration,
    /// Time from `Finished` notification to the consuming scheduler poll.
    pub write_finished_to_scheduler_poll: Duration,
    /// Sum of the non-overlapping phases above.
    pub exclusive_sum: Duration,
    /// Full-command time not covered by the explicitly measured phases.
    pub residual: Duration,
    /// Whether measured exclusive phases exceeded the full-command duration.
    pub accounting_violation: bool,
}

impl PrewriteCommandDiagnostic {
    /// Starts timing a Prewrite command before latch acquisition.
    pub fn new() -> Self {
        Self::new_at(diagnostic_now_ns())
    }

    fn new_at(started_at_ns: u64) -> Self {
        Self {
            started_at_ns,
            latch_wait_started_at_ns: AtomicU64::new(0),
            latch_wait_finished_at_ns: AtomicU64::new(0),
            scheduler_submitted_at_ns: AtomicU64::new(0),
            scheduler_first_poll_wait_ns: AtomicU64::new(0),
            snapshot_started_at_ns: AtomicU64::new(0),
            snapshot_core_ns: AtomicU64::new(0),
            snapshot_callback_at_ns: AtomicU64::new(0),
            snapshot_callback_to_poll_ns: AtomicU64::new(0),
            async_write_started_at_ns: AtomicU64::new(0),
            async_write_engine_ns: AtomicU64::new(0),
            write_finished_at_ns: AtomicU64::new(0),
            write_finished_to_poll_ns: AtomicU64::new(0),
            finished: AtomicBool::new(false),
        }
    }

    /// Marks the start of latch waiting after command lock construction.
    pub fn mark_latch_wait_started(&self) {
        self.mark_latch_wait_started_at(diagnostic_now_ns());
    }

    fn mark_latch_wait_started_at(&self, now_ns: u64) {
        self.latch_wait_started_at_ns
            .store(now_ns, Ordering::Release);
    }

    /// Marks the end of latch waiting, either after acquisition or on an early
    /// terminal error. Only the first mark is retained.
    pub fn mark_latch_wait_finished(&self) -> Duration {
        self.mark_latch_wait_finished_at(diagnostic_now_ns())
    }

    fn mark_latch_wait_finished_at(&self, now_ns: u64) -> Duration {
        let _ = self.latch_wait_finished_at_ns.compare_exchange(
            0,
            now_ns,
            Ordering::Relaxed,
            Ordering::Relaxed,
        );
        let started_at_ns = self.latch_wait_started_at_ns.load(Ordering::Acquire);
        let finished_at_ns = self.latch_wait_finished_at_ns.load(Ordering::Relaxed);
        let wait_ns = if started_at_ns == 0 {
            0
        } else {
            finished_at_ns.saturating_sub(started_at_ns)
        };
        Duration::from_nanos(wait_ns)
    }

    /// Marks submission to the scheduler pool.
    pub fn mark_scheduler_submitted(&self) {
        self.scheduler_submitted_at_ns
            .store(diagnostic_now_ns(), Ordering::Release);
    }

    #[cfg(test)]
    fn mark_scheduler_submitted_at(&self, now_ns: u64) {
        self.scheduler_submitted_at_ns
            .store(now_ns, Ordering::Release);
    }

    /// Marks the first scheduler poll and returns its wait from submission.
    pub fn mark_scheduler_first_polled(&self) -> Option<Duration> {
        self.mark_scheduler_first_polled_at(diagnostic_now_ns())
    }

    fn mark_scheduler_first_polled_at(&self, now_ns: u64) -> Option<Duration> {
        let submitted_at_ns = self.scheduler_submitted_at_ns.load(Ordering::Acquire);
        if submitted_at_ns == 0 {
            return None;
        }
        let wait_ns = now_ns.saturating_sub(submitted_at_ns);
        self.scheduler_first_poll_wait_ns
            .store(wait_ns, Ordering::Relaxed);
        Some(Duration::from_nanos(wait_ns))
    }

    /// Marks the start of snapshot acquisition immediately before the engine
    /// call.
    pub fn mark_snapshot_started(&self) {
        self.snapshot_started_at_ns
            .store(diagnostic_now_ns(), Ordering::Relaxed);
    }

    /// Marks a completed snapshot callback immediately before waking its
    /// future.
    pub fn mark_snapshot_callback(&self) {
        self.mark_snapshot_callback_at(diagnostic_now_ns());
    }

    fn mark_snapshot_callback_at(&self, now_ns: u64) {
        let started_at_ns = self.snapshot_started_at_ns.load(Ordering::Relaxed);
        if started_at_ns != 0 {
            self.snapshot_core_ns
                .store(now_ns.saturating_sub(started_at_ns), Ordering::Relaxed);
        }
        self.snapshot_callback_at_ns
            .store(now_ns, Ordering::Release);
    }

    /// Marks the scheduler poll that consumes the completed snapshot callback.
    pub fn mark_snapshot_polled(&self) -> Option<Duration> {
        self.mark_snapshot_polled_at(diagnostic_now_ns())
    }

    fn mark_snapshot_polled_at(&self, now_ns: u64) -> Option<Duration> {
        let callback_at_ns = self.snapshot_callback_at_ns.load(Ordering::Acquire);
        if callback_at_ns == 0 {
            return None;
        }
        let wait_ns = now_ns.saturating_sub(callback_at_ns);
        self.snapshot_callback_to_poll_ns
            .store(wait_ns, Ordering::Relaxed);
        Some(Duration::from_nanos(wait_ns))
    }

    /// Marks the start of the async engine write before invoking the engine.
    pub fn mark_async_write_started(&self) {
        self.async_write_started_at_ns
            .store(diagnostic_now_ns(), Ordering::Relaxed);
    }

    /// Marks `WriteEvent::Finished` notification immediately before wakeup.
    pub fn mark_write_finished(&self) {
        self.mark_write_finished_at(diagnostic_now_ns());
    }

    fn mark_write_finished_at(&self, now_ns: u64) {
        let started_at_ns = self.async_write_started_at_ns.load(Ordering::Relaxed);
        if started_at_ns != 0 {
            self.async_write_engine_ns
                .store(now_ns.saturating_sub(started_at_ns), Ordering::Relaxed);
        }
        self.write_finished_at_ns.store(now_ns, Ordering::Release);
    }

    /// Marks the scheduler poll that consumes `WriteEvent::Finished`.
    pub fn mark_write_finished_polled(&self) -> Option<Duration> {
        self.mark_write_finished_polled_at(diagnostic_now_ns())
    }

    fn mark_write_finished_polled_at(&self, now_ns: u64) -> Option<Duration> {
        let finished_at_ns = self.write_finished_at_ns.load(Ordering::Acquire);
        if finished_at_ns == 0 {
            return None;
        }
        let wait_ns = now_ns.saturating_sub(finished_at_ns);
        self.write_finished_to_poll_ns
            .store(wait_ns, Ordering::Relaxed);
        Some(Duration::from_nanos(wait_ns))
    }

    /// Completes the observation once and returns its accounting snapshot.
    pub fn finish(&self) -> Option<PrewriteCommandDiagnosticSnapshot> {
        self.finish_at(diagnostic_now_ns())
    }

    fn finish_at(&self, finished_at_ns: u64) -> Option<PrewriteCommandDiagnosticSnapshot> {
        if self
            .finished
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Relaxed)
            .is_err()
        {
            return None;
        }

        let full_ns = finished_at_ns.saturating_sub(self.started_at_ns);
        let latch_wait_started_at_ns = self.latch_wait_started_at_ns.load(Ordering::Relaxed);
        let latch_wait_ns = if latch_wait_started_at_ns == 0 {
            0
        } else {
            self.latch_wait_finished_at_ns
                .load(Ordering::Relaxed)
                .saturating_sub(latch_wait_started_at_ns)
        };
        let scheduler_first_poll_wait_ns =
            self.scheduler_first_poll_wait_ns.load(Ordering::Relaxed);
        let snapshot_core_ns = self.snapshot_core_ns.load(Ordering::Relaxed);
        let snapshot_callback_to_poll_ns =
            self.snapshot_callback_to_poll_ns.load(Ordering::Relaxed);
        let async_write_engine_ns = self.async_write_engine_ns.load(Ordering::Relaxed);
        let write_finished_to_poll_ns = self.write_finished_to_poll_ns.load(Ordering::Relaxed);
        let exclusive_sum_ns = [
            latch_wait_ns,
            scheduler_first_poll_wait_ns,
            snapshot_core_ns,
            snapshot_callback_to_poll_ns,
            async_write_engine_ns,
            write_finished_to_poll_ns,
        ]
        .iter()
        .copied()
        .fold(0_u64, u64::saturating_add);
        let accounting_violation = exclusive_sum_ns > full_ns;

        Some(PrewriteCommandDiagnosticSnapshot {
            full_command: Duration::from_nanos(full_ns),
            latch_wait: Duration::from_nanos(latch_wait_ns),
            scheduler_first_poll_wait: Duration::from_nanos(scheduler_first_poll_wait_ns),
            snapshot_core: Duration::from_nanos(snapshot_core_ns),
            snapshot_callback_to_scheduler_poll: Duration::from_nanos(snapshot_callback_to_poll_ns),
            async_write_engine: Duration::from_nanos(async_write_engine_ns),
            write_finished_to_scheduler_poll: Duration::from_nanos(write_finished_to_poll_ns),
            exclusive_sum: Duration::from_nanos(exclusive_sum_ns),
            residual: Duration::from_nanos(full_ns.saturating_sub(exclusive_sum_ns)),
            accounting_violation,
        })
    }
}

impl Default for PrewriteCommandDiagnostic {
    fn default() -> Self {
        Self::new()
    }
}

pub type Callback<T> = Box<dyn FnOnce(Result<T>) + Send>;
pub type OnAppliedCb = Box<dyn FnOnce(&mut Result<()>) + Send>;
pub type ExtCallback = Box<dyn FnOnce() + Send>;
pub type Result<T> = result::Result<T, Error>;

#[derive(Debug, PartialEq, Clone)]
pub enum Modify {
    Delete(CfName, Key),
    Put(CfName, Key, Value),
    PessimisticLock(Key, PessimisticLock),
    // cf_name, start_key, end_key, notify_only
    DeleteRange(CfName, Key, Key, bool),
}

impl Modify {
    pub fn size(&self) -> usize {
        let cf = match self {
            Modify::Delete(cf, _) => cf,
            Modify::Put(cf, ..) => cf,
            Modify::PessimisticLock(..) => &CF_LOCK,
            Modify::DeleteRange(..) => unreachable!(),
        };
        let cf_size = if cf == &CF_DEFAULT { 0 } else { cf.len() };

        match self {
            Modify::Delete(_, k) => cf_size + k.as_encoded().len(),
            Modify::Put(_, k, v) => cf_size + k.as_encoded().len() + v.len(),
            Modify::PessimisticLock(k, _) => cf_size + k.as_encoded().len(), // FIXME: inaccurate
            Modify::DeleteRange(..) => unreachable!(),
        }
    }

    pub fn key(&self) -> &Key {
        match self {
            Modify::Delete(_, ref k) => k,
            Modify::Put(_, ref k, _) => k,
            Modify::PessimisticLock(ref k, _) => k,
            Modify::DeleteRange(..) => unreachable!(),
        }
    }
}

impl From<Modify> for raft_cmdpb::Request {
    fn from(m: Modify) -> raft_cmdpb::Request {
        let mut req = raft_cmdpb::Request::default();
        match m {
            Modify::Delete(cf, k) => {
                let mut delete = raft_cmdpb::DeleteRequest::default();
                delete.set_key(k.into_encoded());
                if cf != CF_DEFAULT {
                    delete.set_cf(cf.to_string());
                }
                req.set_cmd_type(raft_cmdpb::CmdType::Delete);
                req.set_delete(delete);
            }
            Modify::Put(cf, k, v) => {
                let mut put = raft_cmdpb::PutRequest::default();
                put.set_key(k.into_encoded());
                put.set_value(v);
                if cf != CF_DEFAULT {
                    put.set_cf(cf.to_string());
                }
                req.set_cmd_type(raft_cmdpb::CmdType::Put);
                req.set_put(put);
            }
            Modify::PessimisticLock(k, lock) => {
                let v = lock.into_lock().to_bytes();
                let mut put = raft_cmdpb::PutRequest::default();
                put.set_key(k.into_encoded());
                put.set_value(v);
                put.set_cf(CF_LOCK.to_string());
                req.set_cmd_type(raft_cmdpb::CmdType::Put);
                req.set_put(put);
            }
            Modify::DeleteRange(cf, start_key, end_key, notify_only) => {
                let mut delete_range = raft_cmdpb::DeleteRangeRequest::default();
                delete_range.set_cf(cf.to_string());
                delete_range.set_start_key(start_key.into_encoded());
                delete_range.set_end_key(end_key.into_encoded());
                delete_range.set_notify_only(notify_only);
                req.set_cmd_type(raft_cmdpb::CmdType::DeleteRange);
                req.set_delete_range(delete_range);
            }
        };
        req
    }
}

// For test purpose only. It converts raft requests back into the generic
// in-memory engine's modifications.
impl From<raft_cmdpb::Request> for Modify {
    fn from(mut req: raft_cmdpb::Request) -> Modify {
        let name_to_cf = |name: &str| -> Option<CfName> {
            engine_traits::name_to_cf(name)
                .or_else(|| TEST_ENGINE_CFS.iter().copied().find(|c| name == *c))
        };

        match req.get_cmd_type() {
            raft_cmdpb::CmdType::Delete => {
                let delete = req.mut_delete();
                Modify::Delete(
                    name_to_cf(delete.get_cf()).unwrap(),
                    Key::from_encoded(delete.take_key()),
                )
            }
            raft_cmdpb::CmdType::Put => {
                let put = req.mut_put();
                Modify::Put(
                    name_to_cf(put.get_cf()).unwrap(),
                    Key::from_encoded(put.take_key()),
                    put.take_value(),
                )
            }
            raft_cmdpb::CmdType::DeleteRange => {
                let delete_range = req.mut_delete_range();
                Modify::DeleteRange(
                    name_to_cf(delete_range.get_cf()).unwrap(),
                    Key::from_encoded(delete_range.take_start_key()),
                    Key::from_encoded(delete_range.take_end_key()),
                    delete_range.get_notify_only(),
                )
            }
            _ => {
                unimplemented!()
            }
        }
    }
}

impl PessimisticLockPair for Modify {
    fn as_pair(&self) -> (&Key, &PessimisticLock) {
        match self {
            Modify::PessimisticLock(k, lock) => (k, lock),
            _ => panic!("not a pessimistic lock"),
        }
    }

    fn into_pair(self) -> (Key, PessimisticLock) {
        match self {
            Modify::PessimisticLock(k, lock) => (k, lock),
            _ => panic!("not a pessimistic lock"),
        }
    }
}

pub struct TxnFileWriteData {
    pub txn_file_ref: TxnFileRef,
    pub write_bytes: usize, // For flow control.
}

#[derive(Default)]
pub struct WriteData {
    pub modifies: Vec<Modify>,
    pub extra: TxnExtra,
    /// Optional per-command timing state for the #5774 test-image diagnostic.
    pub prewrite_diagnostic: Option<Arc<PrewriteCommandDiagnostic>>,
    pub deadline: Option<Deadline>,
    pub disk_full_opt: DiskFullOpt,
    pub txn_file: Option<TxnFileWriteData>,
    pub backup_ts_checked: Option<TrackedBackupTs>,
}

impl From<Vec<Modify>> for WriteData {
    fn from(modifies: Vec<Modify>) -> Self {
        Self::from_modifies(modifies)
    }
}

impl WriteData {
    pub fn new(
        modifies: Vec<Modify>,
        extra: TxnExtra,
        backup_ts_checked: Option<TrackedBackupTs>,
    ) -> Self {
        Self {
            modifies,
            extra,
            prewrite_diagnostic: None,
            deadline: None,
            disk_full_opt: DiskFullOpt::NotAllowedOnFull,
            txn_file: None,
            backup_ts_checked,
        }
    }

    pub fn from_modifies(modifies: Vec<Modify>) -> Self {
        Self::new(modifies, TxnExtra::default(), None)
    }

    pub fn size(&self) -> usize {
        let mut total = 0;
        for m in &self.modifies {
            total += m.size();
        }
        if let Some(txn_file) = &self.txn_file {
            // The size is used by flow controller. Writing txn file costs less than normal
            // writes, but we still need the flow control to limit the size of L0 tables.
            // TODO: need to add a limiter in txn chunk manager.
            total += txn_file.write_bytes / TXN_FILE_WRITE_BYTES_DISCOUNT;
        }
        total
    }

    pub fn set_allowed_on_disk_almost_full(&mut self) {
        self.disk_full_opt = DiskFullOpt::AllowedOnAlmostFull
    }

    pub fn set_disk_full_opt(&mut self, level: DiskFullOpt) {
        self.disk_full_opt = level
    }

    pub fn set_req_type(&mut self, tp: ReqType) {
        self.extra.req_type = tp;
    }

    pub fn set_shared_lock_lifecycle(&mut self, enabled: bool) {
        self.extra.shared_lock_lifecycle = enabled;
    }
}

/// Events that can subscribed from the `WriteSubscriber`.
pub enum WriteEvent {
    Proposed,
    Committed,
    /// The write is either aborted or applied.
    Finished(Result<()>),
}

impl WriteEvent {
    pub const EVENT_PROPOSED: u8 = 1;
    pub const EVENT_COMMITTED: u8 = 1 << 1;
    pub const ALL_EVENTS: u8 = Self::EVENT_PROPOSED | Self::EVENT_COMMITTED;
    pub const BASIC_EVENT: u8 = 0;

    #[inline]
    pub fn event_capacity(subscribed: u8) -> usize {
        1 + Self::subscribed_proposed(subscribed) as usize
            + Self::subscribed_committed(subscribed) as usize
    }

    #[inline]
    pub fn subscribed_proposed(ev: u8) -> bool {
        ev & Self::EVENT_PROPOSED != 0
    }

    #[inline]
    pub fn subscribed_committed(ev: u8) -> bool {
        ev & Self::EVENT_COMMITTED != 0
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ExtraRegionOverride {
    pub region_id: u64,
    pub region_epoch: RegionEpoch,
    pub peer: Peer,
    pub check_term: Option<u64>,
}

#[derive(Debug, Clone, Default)]
pub struct SnapContext<'a> {
    pub pb_ctx: &'a Context,
    /// Optional per-command timing state for the #5774 test-image diagnostic.
    pub prewrite_diagnostic: Option<Arc<PrewriteCommandDiagnostic>>,
    pub read_id: Option<ThreadReadId>,
    // When start_ts is None and `stale_read` is true, it means acquire a snapshot without any
    // consistency guarantee.
    pub start_ts: Option<TimeStamp>,
    // `key_ranges` is used in replica read. It will send to
    // the leader via raft "read index" to check memory locks.
    pub key_ranges: Vec<KeyRange>,
    // extra_region_override overrides some context fields in the `pb_ctx` for the secondary
    // regions.
    // The "extra region" means the regions that are not the source region
    // in a request.
    // For example, if a cop-task contains a `IndexLookUp` executor which needs to
    // access look up the primary rows,
    // it will set this field to get the extra region snapshot
    // in lookup phase.
    pub extra_region_override: Option<ExtraRegionOverride>,
}

/// Engine defines the common behaviour for a storage engine type.
pub trait Engine: Send + Clone + 'static {
    type Snap: Snapshot;
    type Local;

    /// Local storage engine.
    ///
    /// If local engine can't be accessed directly, `None` is returned.
    /// Engines without a local handle return `None`.
    fn kv_engine(&self) -> Option<Self::Local>;

    type RaftExtension: raft_extension::RaftExtension = FakeExtension;
    /// Get the underlying raft extension.
    fn raft_extension(&self) -> &Self::RaftExtension {
        unimplemented!()
    }

    /// Write modifications into internal local engine directly.
    ///
    /// region_modifies records each region's modifications.
    fn modify_on_kv_engine(&self, region_modifies: HashMap<u64, Vec<Modify>>) -> Result<()>;

    type SnapshotRes: Future<Output = Result<Self::Snap>> + Send + 'static;
    /// Get a snapshot asynchronously.
    ///
    /// Note the snapshot is queried immediately no matter whether the returned
    /// future is polled or not.
    fn async_snapshot(&mut self, ctx: SnapContext<'_>) -> Self::SnapshotRes;

    /// Precheck request which has write with it's context.
    fn precheck_write_with_ctx(&self, _ctx: &Context) -> Result<()> {
        Ok(())
    }

    type WriteRes: Stream<Item = WriteEvent> + Unpin + Send + 'static;
    /// Writes data to the engine asynchronously.
    ///
    /// You can subscribe special events like `EVENT_PROPOSED` and
    /// `EVENT_COMMITTED`.
    ///
    /// `on_applied` is called right in the processing thread before being
    /// fed to the stream.
    ///
    /// Note the write is started no matter whether the returned stream is
    /// polled or not.
    fn async_write(
        &self,
        ctx: &Context,
        batch: WriteData,
        subscribed: u8,
        on_applied: Option<OnAppliedCb>,
        tracker_token: Option<TrackerToken>,
    ) -> Self::WriteRes;

    fn write(&self, ctx: &Context, batch: WriteData) -> Result<()> {
        let f = write(self, ctx, batch, None);
        let timeout = GLOBAL_TIMER_HANDLE
            .delay(Instant::now() + DEFAULT_TIMEOUT)
            .compat();

        futures::executor::block_on(async move {
            futures::select! {
                res = f.fuse() => {
                    if let Some(res) = res {
                        return res;
                    }
                },
                _ = timeout.fuse() => (),
            };
            Err(Error::from(ErrorInner::Timeout(DEFAULT_TIMEOUT)))
        })
    }

    fn snapshot(&mut self, ctx: SnapContext<'_>) -> Result<Self::Snap> {
        let deadline = Instant::now() + DEFAULT_TIMEOUT;
        let timeout = GLOBAL_TIMER_HANDLE.delay(deadline).compat();
        futures::executor::block_on(async move {
            futures::select! {
                res = self.async_snapshot(ctx).fuse() => res,
                _ = timeout.fuse() => Err(Error::from(ErrorInner::Timeout(DEFAULT_TIMEOUT))),
            }
        })
    }

    fn put(&self, ctx: &Context, key: Key, value: Value) -> Result<()> {
        self.put_cf(ctx, CF_DEFAULT, key, value)
    }

    fn put_cf(&self, ctx: &Context, cf: CfName, key: Key, value: Value) -> Result<()> {
        self.write(
            ctx,
            WriteData::from_modifies(vec![Modify::Put(cf, key, value)]),
        )
    }

    fn delete(&self, ctx: &Context, key: Key) -> Result<()> {
        self.delete_cf(ctx, CF_DEFAULT, key)
    }

    fn delete_cf(&self, ctx: &Context, cf: CfName, key: Key) -> Result<()> {
        self.write(ctx, WriteData::from_modifies(vec![Modify::Delete(cf, key)]))
    }

    // Some engines have a `TxnExtraScheduler`. This method is to send the extra
    // to the scheduler.
    fn schedule_txn_extra(&self, _txn_extra: TxnExtra) {}

    fn get_kvengine(&self) -> Option<kvengine::Engine> {
        None
    }
}

/// A Snapshot is a consistent view of the underlying engine at a given point in
/// time.
///
/// Note that this is not an MVCC snapshot, that is a higher level abstraction
/// of a view of TiKV at a specific timestamp. This snapshot is lower-level, a
/// view of the underlying storage.
pub trait Snapshot: Sync + Send + Clone {
    type Iter: Iterator;
    type Ext<'a>: SnapshotExt
    where
        Self: 'a;

    /// Get the value associated with `key` in default column family
    fn get(&self, key: &Key) -> Result<Option<Value>>;

    /// Get the value associated with `key` in `cf` column family
    fn get_cf(&self, cf: CfName, key: &Key) -> Result<Option<Value>>;

    /// Get the value associated with `key` in `cf` column family, with Options
    /// in `opts`
    fn get_cf_opt(&self, opts: ReadOptions, cf: CfName, key: &Key) -> Result<Option<Value>>;

    fn iter(&self, cf: CfName, iter_opt: IterOptions) -> Result<Self::Iter>;

    // The minimum key this snapshot can retrieve.
    #[inline]
    fn lower_bound(&self) -> Option<&[u8]> {
        None
    }

    // The maximum key can be fetched from the snapshot should less than the upper
    // bound.
    #[inline]
    fn upper_bound(&self) -> Option<&[u8]> {
        None
    }

    fn ext(&self) -> Self::Ext<'_>;

    /// Specific for KVEngine.
    fn get_kvengine_snap(&self) -> Option<&kvengine::SnapAccess> {
        None
    }

    fn get_value_cache(&self) -> Option<&kvengine::ValueCache> {
        None
    }

    /// Specific for KVEngine.
    fn is_sync(&self) -> bool {
        true
    }
}

pub trait SnapshotExt {
    /// Retrieves a version that represents the modification status of the
    /// underlying data. Version should be changed when underlying data is
    /// changed.
    ///
    /// If the engine does not support data version, then `None` is returned.
    fn get_data_version(&self) -> Option<u64> {
        None
    }

    fn is_max_ts_synced(&self) -> bool {
        true
    }

    fn get_term(&self) -> Option<NonZeroU64> {
        None
    }

    fn get_txn_extra_op(&self) -> TxnExtraOp {
        if crate::PROBE_OLD_VALUES_IN_TEST.load(Ordering::Relaxed) {
            return TxnExtraOp::ReadOldValue;
        }
        TxnExtraOp::Noop
    }

    fn get_txn_ext(&self) -> Option<&Arc<TxnExt>> {
        None
    }

    fn get_buckets(&self) -> Option<Arc<BucketMeta>> {
        None
    }
}

pub struct DummySnapshotExt;

impl SnapshotExt for DummySnapshotExt {}

pub trait Iterator: Send {
    fn next(&mut self) -> Result<bool>;
    fn prev(&mut self) -> Result<bool>;
    fn seek(&mut self, key: &Key) -> Result<bool>;
    fn seek_for_prev(&mut self, key: &Key) -> Result<bool>;
    fn seek_to_first(&mut self) -> Result<bool>;
    fn seek_to_last(&mut self) -> Result<bool>;
    fn valid(&self) -> Result<bool>;

    fn validate_key(&self, _: &Key) -> Result<()> {
        Ok(())
    }

    /// Only be called when `self.valid() == Ok(true)`.
    fn key(&self) -> &[u8];
    /// Only be called when `self.valid() == Ok(true)`.
    fn value(&self) -> &[u8];
}

#[derive(Debug, PartialEq, Clone, Copy)]
pub enum ScanMode {
    Forward,
    Backward,
    Mixed,
}

#[derive(Debug, Error)]
pub enum ErrorInner {
    #[error("{0:?}")]
    Request(ErrorHeader),
    #[error("timeout after {0:?}")]
    Timeout(Duration),
    #[error("an empty requets")]
    EmptyRequest,
    #[error("key is locked (backoff or cleanup) {0:?}")]
    KeyIsLocked(kvproto::kvrpcpb::LockInfo),
    #[error("undetermined write result {0:?}")]
    Undetermined(String),
    #[error("unknown error {0:?}")]
    Other(#[from] Box<dyn error::Error + Send + Sync>),
}

impl From<ErrorHeader> for ErrorInner {
    fn from(err: ErrorHeader) -> Self {
        Self::Request(err)
    }
}

impl From<engine_traits::Error> for ErrorInner {
    fn from(err: engine_traits::Error) -> Self {
        Self::Request(err.into_other())
    }
}

impl ErrorInner {
    pub fn maybe_clone(&self) -> Option<ErrorInner> {
        match *self {
            ErrorInner::Request(ref e) => Some(ErrorInner::Request(e.clone())),
            ErrorInner::Timeout(d) => Some(ErrorInner::Timeout(d)),
            ErrorInner::EmptyRequest => Some(ErrorInner::EmptyRequest),
            ErrorInner::KeyIsLocked(ref info) => Some(ErrorInner::KeyIsLocked(info.clone())),
            ErrorInner::Undetermined(ref msg) => Some(ErrorInner::Undetermined(msg.clone())),
            ErrorInner::Other(_) => None,
        }
    }
}

#[derive(Debug, Error)]
#[error(transparent)]
pub struct Error(#[from] pub Box<ErrorInner>);

impl Error {
    pub fn maybe_clone(&self) -> Option<Error> {
        self.0.maybe_clone().map(Error::from)
    }
}

impl From<ErrorInner> for Error {
    #[inline]
    fn from(e: ErrorInner) -> Self {
        Error(Box::new(e))
    }
}

impl<T: Into<ErrorInner>> From<T> for Error {
    #[inline]
    default fn from(err: T) -> Self {
        let err = err.into();
        err.into()
    }
}

impl ErrorCodeExt for Error {
    fn error_code(&self) -> ErrorCode {
        match self.0.as_ref() {
            ErrorInner::Request(e) => e.error_code(),
            ErrorInner::KeyIsLocked(_) => error_code::storage::KEY_IS_LOCKED,
            ErrorInner::Undetermined(_) => error_code::storage::UNDETERMINED,
            ErrorInner::Timeout(_) => error_code::storage::TIMEOUT,
            ErrorInner::EmptyRequest => error_code::storage::EMPTY_REQUEST,
            ErrorInner::Other(_) => error_code::storage::UNKNOWN,
        }
    }
}

thread_local! {
    // A pointer to thread local engine. Use raw pointer and `UnsafeCell` to reduce runtime check.
    static TLS_ENGINE_ANY: UnsafeCell<*mut ()> =
        const { UnsafeCell::new(ptr::null_mut()) };
}

/// Execute the closure on the thread local engine.
///
/// # Safety
///
/// Precondition: `TLS_ENGINE_ANY` is non-null.
pub unsafe fn with_tls_engine<E: Engine, F, R>(f: F) -> R
where
    F: FnOnce(&mut E) -> R,
{
    TLS_ENGINE_ANY.with(|e| {
        let engine = *e.get();
        debug_assert!(!engine.is_null(), "TLS engine is not initialized");
        let engine = &mut *(engine as *mut E);
        f(engine)
    })
}

/// Set the thread local engine.
///
/// Postcondition: `TLS_ENGINE_ANY` is non-null.
pub fn set_tls_engine<E: Engine>(engine: E) {
    // Safety: we check that `TLS_ENGINE_ANY` is null to ensure we don't leak an
    // existing engine; we ensure there are no other references to `engine`.
    TLS_ENGINE_ANY.with(move |e| unsafe {
        if (*e.get()).is_null() {
            let engine = Box::into_raw(Box::new(engine)) as *mut ();
            *e.get() = engine;
        }
    });
}

/// Destroy the thread local engine.
///
/// Postcondition: `TLS_ENGINE_ANY` is null.
///
/// # Safety
///
/// The current tls engine must have the same type as `E` (or at least
/// there destructors must be compatible).
pub unsafe fn destroy_tls_engine<E: Engine>() {
    // Safety: we check that `TLS_ENGINE_ANY` is non-null, we must ensure that
    // references to `TLS_ENGINE_ANY` can never be stored outside of
    // `TLS_ENGINE_ANY`.
    TLS_ENGINE_ANY.with(|e| {
        let ptr = *e.get();
        if !ptr.is_null() {
            drop(Box::from_raw(ptr as *mut E));
            *e.get() = ptr::null_mut();
        }
    });
}

/// Get a snapshot of `engine`.
pub fn snapshot<E: Engine>(
    engine: &mut E,
    ctx: SnapContext<'_>,
) -> impl std::future::Future<Output = Result<E::Snap>> {
    let begin = Instant::now();
    let val = engine.async_snapshot(ctx);
    // make engine not cross yield point
    async move {
        let result = val.await;
        with_tls_tracker(|tracker| {
            tracker.metrics.get_snapshot_nanos += begin.elapsed().as_nanos() as u64;
        });
        fail_point!("after-snapshot");
        result
    }
}

pub fn write<E: Engine>(
    engine: &E,
    ctx: &Context,
    batch: WriteData,
    on_applied: Option<OnAppliedCb>,
) -> impl std::future::Future<Output = Option<Result<()>>> {
    let mut res = engine.async_write(ctx, batch, WriteEvent::BASIC_EVENT, on_applied, None);
    async move {
        loop {
            match res.next().await {
                Some(WriteEvent::Finished(res)) => return Some(res),
                Some(_) => (),
                None => return None,
            }
        }
    }
}

pub const TEST_ENGINE_CFS: &[CfName] = &[CF_DEFAULT, "cf"];

pub mod tests {
    use tikv_util::codec::bytes;

    use super::*;

    pub fn must_put<E: Engine>(engine: &E, key: &[u8], value: &[u8]) {
        engine
            .put(&Context::default(), Key::from_raw(key), value.to_vec())
            .unwrap();
    }

    pub fn must_put_cf<E: Engine>(engine: &E, cf: CfName, key: &[u8], value: &[u8]) {
        engine
            .put_cf(&Context::default(), cf, Key::from_raw(key), value.to_vec())
            .unwrap();
    }

    pub fn must_delete<E: Engine>(engine: &E, key: &[u8]) {
        engine
            .delete(&Context::default(), Key::from_raw(key))
            .unwrap();
    }

    pub fn must_delete_cf<E: Engine>(engine: &E, cf: CfName, key: &[u8]) {
        engine
            .delete_cf(&Context::default(), cf, Key::from_raw(key))
            .unwrap();
    }

    pub fn assert_has<E: Engine>(engine: &mut E, key: &[u8], value: &[u8]) {
        let snapshot = engine.snapshot(Default::default()).unwrap();
        assert_eq!(snapshot.get(&Key::from_raw(key)).unwrap().unwrap(), value);
    }

    pub fn assert_has_cf<E: Engine>(engine: &mut E, cf: CfName, key: &[u8], value: &[u8]) {
        let snapshot = engine.snapshot(Default::default()).unwrap();
        assert_eq!(
            snapshot.get_cf(cf, &Key::from_raw(key)).unwrap().unwrap(),
            value
        );
    }

    pub fn assert_none<E: Engine>(engine: &mut E, key: &[u8]) {
        let snapshot = engine.snapshot(Default::default()).unwrap();
        assert_eq!(snapshot.get(&Key::from_raw(key)).unwrap(), None);
    }

    pub fn assert_none_cf<E: Engine>(engine: &mut E, cf: CfName, key: &[u8]) {
        let snapshot = engine.snapshot(Default::default()).unwrap();
        assert_eq!(snapshot.get_cf(cf, &Key::from_raw(key)).unwrap(), None);
    }

    fn assert_seek<E: Engine>(engine: &mut E, key: &[u8], pair: (&[u8], &[u8])) {
        let snapshot = engine.snapshot(Default::default()).unwrap();
        let mut cursor = Cursor::new(
            snapshot.iter(CF_DEFAULT, IterOptions::default()).unwrap(),
            ScanMode::Mixed,
            false,
        );
        let mut statistics = CfStatistics::default();
        cursor.seek(&Key::from_raw(key), &mut statistics).unwrap();
        assert_eq!(cursor.key(&mut statistics), &*bytes::encode_bytes(pair.0));
        assert_eq!(cursor.value(&mut statistics), pair.1);
    }

    fn assert_reverse_seek<E: Engine>(engine: &mut E, key: &[u8], pair: (&[u8], &[u8])) {
        let snapshot = engine.snapshot(Default::default()).unwrap();
        let mut cursor = Cursor::new(
            snapshot.iter(CF_DEFAULT, IterOptions::default()).unwrap(),
            ScanMode::Mixed,
            false,
        );
        let mut statistics = CfStatistics::default();
        cursor
            .reverse_seek(&Key::from_raw(key), &mut statistics)
            .unwrap();
        assert_eq!(cursor.key(&mut statistics), &*bytes::encode_bytes(pair.0));
        assert_eq!(cursor.value(&mut statistics), pair.1);
    }

    fn assert_near_seek<I: Iterator>(cursor: &mut Cursor<I>, key: &[u8], pair: (&[u8], &[u8])) {
        let mut statistics = CfStatistics::default();
        assert!(
            cursor
                .near_seek(&Key::from_raw(key), &mut statistics)
                .unwrap(),
            "{}",
            log_wrappers::hex_encode_upper(key)
        );
        assert_eq!(cursor.key(&mut statistics), &*bytes::encode_bytes(pair.0));
        assert_eq!(cursor.value(&mut statistics), pair.1);
    }

    fn assert_near_reverse_seek<I: Iterator>(
        cursor: &mut Cursor<I>,
        key: &[u8],
        pair: (&[u8], &[u8]),
    ) {
        let mut statistics = CfStatistics::default();
        assert!(
            cursor
                .near_reverse_seek(&Key::from_raw(key), &mut statistics)
                .unwrap(),
            "{}",
            log_wrappers::hex_encode_upper(key)
        );
        assert_eq!(cursor.key(&mut statistics), &*bytes::encode_bytes(pair.0));
        assert_eq!(cursor.value(&mut statistics), pair.1);
    }

    pub fn test_base_curd_options<E: Engine>(engine: &mut E) {
        test_get_put(engine);
        test_batch(engine);
        test_empty_seek(engine);
        test_seek(engine);
        test_near_seek(engine);
        test_cf(engine);
        test_empty_write(engine);
    }

    fn test_get_put<E: Engine>(engine: &mut E) {
        assert_none(engine, b"x");
        must_put(engine, b"x", b"1");
        assert_has(engine, b"x", b"1");
        must_put(engine, b"x", b"2");
        assert_has(engine, b"x", b"2");
    }

    fn test_batch<E: Engine>(engine: &mut E) {
        engine
            .write(
                &Context::default(),
                WriteData::from_modifies(vec![
                    Modify::Put(CF_DEFAULT, Key::from_raw(b"x"), b"1".to_vec()),
                    Modify::Put(CF_DEFAULT, Key::from_raw(b"y"), b"2".to_vec()),
                ]),
            )
            .unwrap();
        assert_has(engine, b"x", b"1");
        assert_has(engine, b"y", b"2");

        engine
            .write(
                &Context::default(),
                WriteData::from_modifies(vec![
                    Modify::Delete(CF_DEFAULT, Key::from_raw(b"x")),
                    Modify::Delete(CF_DEFAULT, Key::from_raw(b"y")),
                ]),
            )
            .unwrap();
        assert_none(engine, b"y");
        assert_none(engine, b"y");
    }

    fn test_seek<E: Engine>(engine: &mut E) {
        must_put(engine, b"x", b"1");
        assert_seek(engine, b"x", (b"x", b"1"));
        assert_seek(engine, b"a", (b"x", b"1"));
        assert_reverse_seek(engine, b"x1", (b"x", b"1"));
        must_put(engine, b"z", b"2");
        assert_seek(engine, b"y", (b"z", b"2"));
        assert_seek(engine, b"x\x00", (b"z", b"2"));
        assert_reverse_seek(engine, b"y", (b"x", b"1"));
        assert_reverse_seek(engine, b"z", (b"x", b"1"));
        let snapshot = engine.snapshot(Default::default()).unwrap();
        let mut iter = Cursor::new(
            snapshot.iter(CF_DEFAULT, IterOptions::default()).unwrap(),
            ScanMode::Mixed,
            false,
        );
        let mut statistics = CfStatistics::default();
        assert!(
            !iter
                .seek(&Key::from_raw(b"z\x00"), &mut statistics)
                .unwrap()
        );
        assert!(
            !iter
                .reverse_seek(&Key::from_raw(b"x"), &mut statistics)
                .unwrap()
        );
        must_delete(engine, b"x");
        must_delete(engine, b"z");
    }

    fn test_near_seek<E: Engine>(engine: &mut E) {
        must_put(engine, b"x", b"1");
        must_put(engine, b"z", b"2");
        let snapshot = engine.snapshot(Default::default()).unwrap();
        let mut cursor = Cursor::new(
            snapshot.iter(CF_DEFAULT, IterOptions::default()).unwrap(),
            ScanMode::Mixed,
            false,
        );
        assert_near_seek(&mut cursor, b"x", (b"x", b"1"));
        assert_near_seek(&mut cursor, b"a", (b"x", b"1"));
        assert_near_reverse_seek(&mut cursor, b"z1", (b"z", b"2"));
        assert_near_reverse_seek(&mut cursor, b"x1", (b"x", b"1"));
        assert_near_seek(&mut cursor, b"y", (b"z", b"2"));
        assert_near_seek(&mut cursor, b"x\x00", (b"z", b"2"));
        let mut statistics = CfStatistics::default();
        assert!(
            !cursor
                .near_seek(&Key::from_raw(b"z\x00"), &mut statistics)
                .unwrap()
        );
        // Insert many key-values between 'x' and 'z' then near_seek will fallback to
        // seek.
        for i in 0..super::SEEK_BOUND {
            let key = format!("y{}", i);
            must_put(engine, key.as_bytes(), b"3");
        }
        let snapshot = engine.snapshot(Default::default()).unwrap();
        let mut cursor = Cursor::new(
            snapshot.iter(CF_DEFAULT, IterOptions::default()).unwrap(),
            ScanMode::Mixed,
            false,
        );
        assert_near_seek(&mut cursor, b"x", (b"x", b"1"));
        assert_near_seek(&mut cursor, b"z", (b"z", b"2"));

        must_delete(engine, b"x");
        must_delete(engine, b"z");
        for i in 0..super::SEEK_BOUND {
            let key = format!("y{}", i);
            must_delete(engine, key.as_bytes());
        }
    }

    fn test_empty_seek<E: Engine>(engine: &mut E) {
        let snapshot = engine.snapshot(Default::default()).unwrap();
        let mut cursor = Cursor::new(
            snapshot.iter(CF_DEFAULT, IterOptions::default()).unwrap(),
            ScanMode::Mixed,
            false,
        );
        let mut statistics = CfStatistics::default();
        assert!(
            !cursor
                .near_reverse_seek(&Key::from_raw(b"x"), &mut statistics)
                .unwrap()
        );
        assert!(
            !cursor
                .near_reverse_seek(&Key::from_raw(b"z"), &mut statistics)
                .unwrap()
        );
        assert!(
            !cursor
                .near_reverse_seek(&Key::from_raw(b"w"), &mut statistics)
                .unwrap()
        );
        assert!(
            !cursor
                .near_seek(&Key::from_raw(b"x"), &mut statistics)
                .unwrap()
        );
        assert!(
            !cursor
                .near_seek(&Key::from_raw(b"z"), &mut statistics)
                .unwrap()
        );
        assert!(
            !cursor
                .near_seek(&Key::from_raw(b"w"), &mut statistics)
                .unwrap()
        );
    }

    macro_rules! assert_seek {
        ($cursor:ident, $func:ident, $k:expr, $res:ident) => {{
            let mut statistics = CfStatistics::default();
            assert_eq!(
                $cursor.$func(&$k, &mut statistics).unwrap(),
                $res.is_some(),
                "assert_seek {} failed exp {:?}",
                $k,
                $res
            );
            if let Some((ref k, ref v)) = $res {
                assert_eq!(
                    $cursor.key(&mut statistics),
                    bytes::encode_bytes(k.as_bytes()).as_slice()
                );
                assert_eq!($cursor.value(&mut statistics), v.as_bytes());
            }
        }};
    }

    #[derive(PartialEq, Clone, Copy)]
    enum SeekMode {
        Normal,
        Reverse,
        ForPrev,
    }

    // use step to control the distance between target key and current key in
    // cursor.
    fn test_linear_seek<S: Snapshot>(
        snapshot: &S,
        mode: ScanMode,
        seek_mode: SeekMode,
        start_idx: usize,
        step: usize,
    ) {
        let mut cursor = Cursor::new(
            snapshot.iter(CF_DEFAULT, IterOptions::default()).unwrap(),
            mode,
            false,
        );
        let mut near_cursor = Cursor::new(
            snapshot.iter(CF_DEFAULT, IterOptions::default()).unwrap(),
            mode,
            false,
        );
        let limit = (SEEK_BOUND as usize * 10 + 50 - 1) * 2;

        for (_, mut i) in (start_idx..(SEEK_BOUND as usize * 30))
            .enumerate()
            .filter(|&(i, _)| i % step == 0)
        {
            if seek_mode != SeekMode::Normal {
                i = SEEK_BOUND as usize * 30 - 1 - i;
            }
            let key = format!("key_{:03}", i);
            let seek_key = Key::from_raw(key.as_bytes());
            let exp_kv = if i <= 100 {
                match seek_mode {
                    SeekMode::Reverse => None,
                    SeekMode::ForPrev if i < 100 => None,
                    SeekMode::Normal | SeekMode::ForPrev => {
                        Some(("key_100".to_owned(), "value_50".to_owned()))
                    }
                }
            } else if i <= limit {
                if seek_mode == SeekMode::Reverse {
                    Some((
                        format!("key_{}", (i - 1) / 2 * 2),
                        format!("value_{}", (i - 1) / 2),
                    ))
                } else if seek_mode == SeekMode::ForPrev {
                    Some((format!("key_{}", i / 2 * 2), format!("value_{}", i / 2)))
                } else {
                    Some((
                        format!("key_{}", i.div_ceil(2) * 2),
                        format!("value_{}", i.div_ceil(2)),
                    ))
                }
            } else if seek_mode != SeekMode::Normal {
                Some((
                    format!("key_{:03}", limit),
                    format!("value_{:03}", limit / 2),
                ))
            } else {
                None
            };

            match seek_mode {
                SeekMode::Reverse => {
                    assert_seek!(cursor, reverse_seek, seek_key, exp_kv);
                    assert_seek!(near_cursor, near_reverse_seek, seek_key, exp_kv);
                }
                SeekMode::Normal => {
                    assert_seek!(cursor, seek, seek_key, exp_kv);
                    assert_seek!(near_cursor, near_seek, seek_key, exp_kv);
                }
                SeekMode::ForPrev => {
                    assert_seek!(cursor, seek_for_prev, seek_key, exp_kv);
                    assert_seek!(near_cursor, near_seek_for_prev, seek_key, exp_kv);
                }
            }
        }
    }

    pub fn test_linear<E: Engine>(engine: &mut E) {
        for i in 50..50 + SEEK_BOUND * 10 {
            let key = format!("key_{}", i * 2);
            let value = format!("value_{}", i);
            must_put(engine, key.as_bytes(), value.as_bytes());
        }
        let snapshot = engine.snapshot(Default::default()).unwrap();

        for step in 1..SEEK_BOUND as usize * 3 {
            for start in 0..10 {
                test_linear_seek(
                    &snapshot,
                    ScanMode::Forward,
                    SeekMode::Normal,
                    start * SEEK_BOUND as usize,
                    step,
                );
                test_linear_seek(
                    &snapshot,
                    ScanMode::Backward,
                    SeekMode::Reverse,
                    start * SEEK_BOUND as usize,
                    step,
                );
                test_linear_seek(
                    &snapshot,
                    ScanMode::Backward,
                    SeekMode::ForPrev,
                    start * SEEK_BOUND as usize,
                    step,
                );
            }
        }
        for &seek_mode in &[SeekMode::Reverse, SeekMode::Normal, SeekMode::ForPrev] {
            for step in 1..SEEK_BOUND as usize * 3 {
                for start in 0..10 {
                    test_linear_seek(
                        &snapshot,
                        ScanMode::Mixed,
                        seek_mode,
                        start * SEEK_BOUND as usize,
                        step,
                    );
                }
            }
        }
    }

    fn test_cf<E: Engine>(engine: &mut E) {
        assert_none_cf(engine, "cf", b"key");
        must_put_cf(engine, "cf", b"key", b"value");
        assert_has_cf(engine, "cf", b"key", b"value");
        must_delete_cf(engine, "cf", b"key");
        assert_none_cf(engine, "cf", b"key");
    }

    fn test_empty_write<E: Engine>(engine: &E) {
        engine
            .write(&Context::default(), WriteData::default())
            .unwrap_err();
    }

    pub fn test_cfs_statistics<E: Engine>(engine: &mut E) {
        must_put(engine, b"foo", b"bar1");
        must_put(engine, b"foo2", b"bar2");
        must_put(engine, b"foo3", b"bar3"); // deleted
        must_put(engine, b"foo4", b"bar4");
        must_put(engine, b"foo42", b"bar42"); // deleted
        must_put(engine, b"foo5", b"bar5"); // deleted
        must_put(engine, b"foo6", b"bar6");
        must_delete(engine, b"foo3");
        must_delete(engine, b"foo42");
        must_delete(engine, b"foo5");

        let snapshot = engine.snapshot(Default::default()).unwrap();
        let mut iter = Cursor::new(
            snapshot.iter(CF_DEFAULT, IterOptions::default()).unwrap(),
            ScanMode::Forward,
            false,
        );

        let mut statistics = CfStatistics::default();
        iter.seek(&Key::from_raw(b"foo30"), &mut statistics)
            .unwrap();

        assert_eq!(iter.key(&mut statistics), &*bytes::encode_bytes(b"foo4"));
        assert_eq!(iter.value(&mut statistics), b"bar4");
        assert_eq!(statistics.seek, 1);

        let mut statistics = CfStatistics::default();
        iter.near_seek(&Key::from_raw(b"foo55"), &mut statistics)
            .unwrap();

        assert_eq!(iter.key(&mut statistics), &*bytes::encode_bytes(b"foo6"));
        assert_eq!(iter.value(&mut statistics), b"bar6");
        assert_eq!(statistics.seek, 0);
        assert_eq!(statistics.next, 1);

        let mut statistics = CfStatistics::default();
        iter.prev(&mut statistics);

        assert_eq!(iter.key(&mut statistics), &*bytes::encode_bytes(b"foo4"));
        assert_eq!(iter.value(&mut statistics), b"bar4");
        assert_eq!(statistics.prev, 1);

        iter.prev(&mut statistics);
        assert_eq!(iter.key(&mut statistics), &*bytes::encode_bytes(b"foo2"));
        assert_eq!(iter.value(&mut statistics), b"bar2");
        assert_eq!(statistics.prev, 2);

        iter.prev(&mut statistics);
        assert_eq!(iter.key(&mut statistics), &*bytes::encode_bytes(b"foo"));
        assert_eq!(iter.value(&mut statistics), b"bar1");
        assert_eq!(statistics.prev, 3);
    }
}

#[cfg(test)]
mod unit_tests {
    use engine_traits::CF_WRITE;

    use super::*;
    use crate::raft_cmdpb;

    #[test]
    fn test_prewrite_command_diagnostic_accounts_non_overlapping_phases() {
        let diagnostic = PrewriteCommandDiagnostic::new_at(100);
        diagnostic.mark_latch_wait_started_at(105);
        assert_eq!(
            diagnostic.mark_latch_wait_finished_at(115),
            Duration::from_nanos(10)
        );
        diagnostic.mark_scheduler_submitted_at(115);
        assert_eq!(
            diagnostic.mark_scheduler_first_polled_at(135),
            Some(Duration::from_nanos(20))
        );
        diagnostic
            .snapshot_started_at_ns
            .store(135, Ordering::Relaxed);
        diagnostic.mark_snapshot_callback_at(165);
        assert_eq!(
            diagnostic.mark_snapshot_polled_at(175),
            Some(Duration::from_nanos(10))
        );
        diagnostic
            .async_write_started_at_ns
            .store(175, Ordering::Relaxed);
        diagnostic.mark_write_finished_at(235);
        assert_eq!(
            diagnostic.mark_write_finished_polled_at(255),
            Some(Duration::from_nanos(20))
        );

        let snapshot = diagnostic.finish_at(300).unwrap();
        assert_eq!(snapshot.full_command, Duration::from_nanos(200));
        assert_eq!(snapshot.snapshot_core, Duration::from_nanos(30));
        assert_eq!(snapshot.async_write_engine, Duration::from_nanos(60));
        assert_eq!(snapshot.exclusive_sum, Duration::from_nanos(150));
        assert_eq!(snapshot.residual, Duration::from_nanos(50));
        assert!(!snapshot.accounting_violation);
        assert!(diagnostic.finish_at(301).is_none());
    }

    #[test]
    fn test_prewrite_command_diagnostic_handles_callback_poll_order_and_errors() {
        let diagnostic = PrewriteCommandDiagnostic::new_at(100);
        assert_eq!(diagnostic.mark_snapshot_polled_at(110), None);
        diagnostic
            .snapshot_started_at_ns
            .store(110, Ordering::Relaxed);
        diagnostic.mark_snapshot_callback_at(130);
        assert_eq!(
            diagnostic.mark_snapshot_polled_at(150),
            Some(Duration::from_nanos(20))
        );

        // A command that fails before async write still produces a bounded
        // snapshot when its scheduler error path explicitly completes it.
        let snapshot = diagnostic.finish_at(180).unwrap();
        assert_eq!(snapshot.async_write_engine, Duration::ZERO);
        assert_eq!(snapshot.write_finished_to_scheduler_poll, Duration::ZERO);
        assert_eq!(snapshot.residual, Duration::from_nanos(40));

        let violation = PrewriteCommandDiagnostic::new_at(1_000);
        violation.mark_latch_wait_started_at(1_000);
        violation
            .latch_wait_finished_at_ns
            .store(1_200, Ordering::Relaxed);
        let snapshot = violation.finish_at(1_100).unwrap();
        assert!(snapshot.accounting_violation);
        assert_eq!(snapshot.residual, Duration::ZERO);
    }

    #[test]
    fn test_prewrite_command_diagnostic_quantized_sub_millisecond_accounting() {
        let diagnostic = PrewriteCommandDiagnostic::new_at(1_000_000);
        diagnostic.mark_latch_wait_started_at(1_000_000);
        diagnostic.mark_latch_wait_finished_at(1_000_000);
        diagnostic.mark_scheduler_submitted_at(1_000_000);
        diagnostic.mark_scheduler_first_polled_at(1_000_000);
        diagnostic
            .snapshot_started_at_ns
            .store(1_000_000, Ordering::Relaxed);
        diagnostic.mark_snapshot_callback_at(1_000_000);
        diagnostic.mark_snapshot_polled_at(1_000_000);

        let snapshot = diagnostic.finish_at(1_000_000).unwrap();
        assert_eq!(snapshot.full_command, Duration::ZERO);
        assert_eq!(snapshot.exclusive_sum, Duration::ZERO);
        assert_eq!(snapshot.residual, Duration::ZERO);
        assert!(!snapshot.accounting_violation);
    }

    #[test]
    fn test_modifies_to_requests() {
        let modifies = vec![
            Modify::Delete(CF_DEFAULT, Key::from_encoded_slice(b"k-del")),
            Modify::Put(
                CF_WRITE,
                Key::from_encoded_slice(b"k-put"),
                b"v-put".to_vec(),
            ),
            Modify::PessimisticLock(
                Key::from_encoded_slice(b"k-lock"),
                PessimisticLock {
                    primary: b"primary".to_vec().into_boxed_slice(),
                    start_ts: 100.into(),
                    ttl: 200,
                    for_update_ts: 101.into(),
                    min_commit_ts: 102.into(),
                    last_change_ts: 80.into(),
                    versions_to_last_change: 2,
                },
            ),
            Modify::DeleteRange(
                CF_DEFAULT,
                Key::from_encoded_slice(b"kd-start"),
                Key::from_encoded_slice(b"kd-end"),
                false,
            ),
        ];

        let requests = vec![
            {
                let mut delete = raft_cmdpb::DeleteRequest::default();
                delete.set_key(b"k-del".to_vec());

                let mut req = raft_cmdpb::Request::default();
                req.set_cmd_type(raft_cmdpb::CmdType::Delete);
                req.set_delete(delete);
                req
            },
            {
                let mut put = raft_cmdpb::PutRequest::default();
                put.set_cf("write".to_string());
                put.set_key(b"k-put".to_vec());
                put.set_value(b"v-put".to_vec());

                let mut req = raft_cmdpb::Request::default();
                req.set_cmd_type(raft_cmdpb::CmdType::Put);
                req.set_put(put);
                req
            },
            {
                let mut put = raft_cmdpb::PutRequest::default();
                put.set_cf("lock".to_string());
                put.set_key(b"k-lock".to_vec());
                put.set_value(
                    PessimisticLock {
                        primary: b"primary".to_vec().into_boxed_slice(),
                        start_ts: 100.into(),
                        ttl: 200,
                        for_update_ts: 101.into(),
                        min_commit_ts: 102.into(),
                        last_change_ts: 80.into(),
                        versions_to_last_change: 2,
                    }
                    .into_lock()
                    .to_bytes(),
                );

                let mut req = raft_cmdpb::Request::default();
                req.set_cmd_type(raft_cmdpb::CmdType::Put);
                req.set_put(put);
                req
            },
            {
                let mut delete_range = raft_cmdpb::DeleteRangeRequest::default();
                delete_range.set_cf("default".to_string());
                delete_range.set_start_key(b"kd-start".to_vec());
                delete_range.set_end_key(b"kd-end".to_vec());
                delete_range.set_notify_only(false);

                let mut req = raft_cmdpb::Request::default();
                req.set_cmd_type(raft_cmdpb::CmdType::DeleteRange);
                req.set_delete_range(delete_range);
                req
            },
        ];

        assert_eq!(
            modifies
                .clone()
                .into_iter()
                .map(Into::into)
                .collect::<Vec<raft_cmdpb::Request>>(),
            requests
        );

        let expect_requests: Vec<_> = modifies
            .into_iter()
            .map(|m| match m {
                Modify::PessimisticLock(k, lock) => {
                    Modify::Put(CF_LOCK, k, lock.into_lock().to_bytes())
                }
                _ => m,
            })
            .collect();
        assert_eq!(
            requests
                .into_iter()
                .map(Into::into)
                .collect::<Vec<Modify>>(),
            expect_requests
        )
    }
}
