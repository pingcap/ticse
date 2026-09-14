// Copyright 2020 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{
    cmp::{Ord, Ordering as CmpOrdering, PartialOrd, Reverse},
    collections::{BTreeMap, BinaryHeap},
    fmt,
    sync::{
        Arc, Mutex as StdMutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
#[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
use std::{
    collections::hash_map::DefaultHasher,
    hash::{Hash, Hasher},
};

use cloud_encryption::EncryptionKey;
use collections::{HashMap, HashMapEntry, HashSet};
use concurrency_manager::ConcurrencyManager;
use crossbeam::atomic::AtomicCell;
use fail::fail_point;
use futures::compat::Future01CompatExt;
use grpcio::Environment;
use kvengine::txn_chunk_manager::TxnChunkManager;
use kvproto::{
    cdcpb::{
        ChangeDataRequest, ClusterIdMismatch as ErrorClusterIdMismatch,
        DuplicateRequest as ErrorDuplicateRequest, Error as EventError, ResolvedTs,
        ScanPriority as CdcpbScanPriority,
    },
    kvrpcpb::ApiVersion,
    metapb::Region,
};
use online_config::{ConfigChange, OnlineConfig};
use pd_client::PdClient;
use raftstore::coprocessor::{CmdBatch, ObserveId};
use resolved_ts::{LeadershipResolver, resolve_by_raft};
use rfstore::{router::CdcHandle, store::StoreRegionMeta};
use security::SecurityManager;
use tikv::{
    config::{CdcConfig, ResolvedTsConfig},
    storage::Statistics,
};
use tikv_util::{
    debug, defer, error, impl_display_as_debug, info,
    memory::MemoryQuota,
    metrics::{ServerIsBusyType, new_server_is_busy},
    mpsc::bounded,
    slow_log,
    sys::thread::ThreadBuildWrapper,
    time::{Instant, Limiter, SlowTimer},
    timer::SteadyTimer,
    warn,
    worker::{Runnable, RunnableWithTimer, ScheduleError, Scheduler},
};
use tokio::runtime::{Builder, Runtime};
#[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
use trace_event::cdc_trace::{
    CdcEventPayload, MinTsBlockedReason, MinTsPdResult, MinTsStage, MinTsTrackerState,
    MultiBatchErrorClass, MultiBatchStage, NOT_APPLICABLE, SinkKind, record as record_cdc_trace,
};
use txn_types::{Key, TimeStamp, TxnExtra, TxnExtraScheduler};

use crate::{
    CdcObserver, Error,
    channel::{CdcEvent, SendError},
    delegate::{Delegate, Downstream, DownstreamId, DownstreamState, MiniLock, on_init_downstream},
    initializer::Initializer,
    metrics::*,
    old_value::{OldValueCache, OldValueCallback},
    scan_scheduler::{
        DispatchBatch, DispatchedScanTask, ScanAdmissionPermit, ScanPermit, ScanPriority,
        ScanScheduler, ScanSchedulerStats,
    },
    service::{Conn, ConnId, RequestId},
};

const METRICS_FLUSH_INTERVAL: u64 = 1_000; // 1s

#[cfg(all(test, debug_assertions, feature = "debug-trace-cdc"))]
pub(crate) static CDC_TRACE_TEST_SERIAL: StdMutex<()> = StdMutex::new(());

fn incremental_scan_timeout(local_file_gc_lifetime: Duration) -> Duration {
    local_file_gc_lifetime * 2 / 3
}

fn is_scan_cancelled(scan: &Initializer) -> bool {
    scan.downstream_state.load() == DownstreamState::Stopped
}

fn flush_oldvalue_stats(statistics: &Statistics, tag: &'static str) {
    for (cf, details) in statistics.details() {
        for (stat, count) in details {
            if count > 0 {
                CDC_OLD_VALUE_SCAN_DETAILS
                    .with_label_values(&[cf, tag, stat])
                    .inc_by(count as u64);
            }
        }
    }
}

fn scan_priority_from_request(request: &ChangeDataRequest) -> ScanPriority {
    match request.get_scan_priority() {
        CdcpbScanPriority::ScanPriorityHigh => ScanPriority::High,
        _ => ScanPriority::Low,
    }
}

async fn get_min_tso_from_pd(pd_client: &dyn PdClient) -> pd_client::Result<TimeStamp> {
    fail::fail_point!("cdc_get_min_tso_error", |_| Err(
        pd_client::Error::TsoServerNotFound
    ));
    pd_client.get_min_tso().await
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
    Downstream {
        conn_id: ConnId,
        request_id: RequestId,
        region_id: u64,
        downstream_id: DownstreamId,
        err: Option<Error>,
    },
    Delegate {
        region_id: u64,
        observe_id: ObserveId,
        err: Error,
    },
}

impl_display_as_debug!(Deregister);

impl fmt::Debug for Deregister {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut de = f.debug_struct("Deregister");
        match self {
            Deregister::Conn(ref conn_id) => de
                .field("deregister", &"conn")
                .field("conn_id", conn_id)
                .finish(),
            Deregister::Request {
                ref conn_id,
                ref request_id,
            } => de
                .field("deregister", &"request")
                .field("conn_id", conn_id)
                .field("request_id", request_id)
                .finish(),
            Deregister::Region {
                ref conn_id,
                ref request_id,
                ref region_id,
            } => de
                .field("deregister", &"region")
                .field("conn_id", conn_id)
                .field("request_id", request_id)
                .field("region_id", region_id)
                .finish(),
            Deregister::Downstream {
                ref conn_id,
                ref request_id,
                ref region_id,
                ref downstream_id,
                ref err,
            } => de
                .field("deregister", &"downstream")
                .field("conn_id", conn_id)
                .field("request_id", request_id)
                .field("region_id", region_id)
                .field("downstream_id", downstream_id)
                .field("err", err)
                .finish(),
            Deregister::Delegate {
                ref region_id,
                ref observe_id,
                ref err,
            } => de
                .field("deregister", &"delegate")
                .field("region_id", region_id)
                .field("observe_id", observe_id)
                .field("err", err)
                .finish(),
        }
    }
}

type InitCallback = Box<dyn FnOnce() + Send>;

/// Completion event sent from a scan worker back to the CDC endpoint.
pub struct ScanCompletion {
    permit: ScanPermit,
    region_id: u64,
    request_id: u64,
}

impl ScanCompletion {
    fn new(permit: ScanPermit, region_id: u64, request_id: u64) -> Self {
        Self {
            permit,
            region_id,
            request_id,
        }
    }

    fn slot_kind(&self) -> &'static str {
        self.permit.slot_kind()
    }

    fn region_id(&self) -> u64 {
        self.region_id
    }

    fn request_id(&self) -> u64 {
        self.request_id
    }

    fn into_permit(self) -> ScanPermit {
        self.permit
    }
}

struct ScanTaskCompletionGuard {
    scheduler: Scheduler<Task>,
    completion: Option<ScanCompletion>,
    admission: Option<ScanAdmissionPermit>,
}

impl ScanTaskCompletionGuard {
    fn new(
        scheduler: Scheduler<Task>,
        completion: ScanCompletion,
        admission: ScanAdmissionPermit,
    ) -> Self {
        Self {
            scheduler,
            completion: Some(completion),
            admission: Some(admission),
        }
    }
}

impl Drop for ScanTaskCompletionGuard {
    fn drop(&mut self) {
        // The endpoint must observe completion to release the scheduler slot,
        // even when normal endpoint tasks already fill the pending queue or the
        // scan worker unwinds before returning.
        drop(self.admission.take());
        let completion = self.completion.take().unwrap();
        let region_id = completion.region_id();
        let request_id = completion.request_id();
        if let Err(e) = self
            .scheduler
            .schedule_force(Task::ScanFinished(completion))
        {
            warn!("cdc schedule scan finished failed";
                "error" => ?e,
                "region_id" => region_id,
                "request_id" => request_id);
        }
    }
}

pub enum Validate {
    Region(u64, Box<dyn FnOnce(Option<&Delegate>) + Send>),
    OldValueCache(Box<dyn FnOnce(&OldValueCache) + Send>),
    UnresolvedRegion(Box<dyn FnOnce(usize) + Send>),
}

/// Context required to expand ordered txn-file CDC records outside raft apply.
#[derive(Clone)]
pub struct TxnFileLoaderContext {
    pub region_id: u64,
    pub region_version: u64,
    pub keyspace_id: u32,
    pub txn_chunk_manager: TxnChunkManager,
    pub encryption_key: Option<EncryptionKey>,
}

#[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
#[derive(Clone, Copy)]
pub(crate) struct MultiBatchTraceMeta {
    region_id: u64,
    batch_cdc_id: u64,
    batch_count: u32,
    command_count: u32,
    first_index: u64,
    last_index: u64,
}

#[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
impl MultiBatchTraceMeta {
    pub(crate) fn from_batches(batches: &[CmdBatch]) -> Self {
        let mut commands = batches.iter().flat_map(|batch| batch.cmds.iter());
        let first_index = commands.next().map_or(NOT_APPLICABLE, |cmd| cmd.index);
        let last_index = commands.last().map_or(first_index, |cmd| cmd.index);
        MultiBatchTraceMeta {
            region_id: batches
                .first()
                .map_or(NOT_APPLICABLE, |batch| batch.region_id),
            batch_cdc_id: batches
                .first()
                .map_or(NOT_APPLICABLE, |batch| trace_observe_id(batch.cdc_id)),
            batch_count: batches.len().try_into().unwrap_or(u32::MAX),
            command_count: batches
                .iter()
                .map(CmdBatch::len)
                .sum::<usize>()
                .try_into()
                .unwrap_or(u32::MAX),
            first_index,
            last_index,
        }
    }

    fn from_batch(batch: &CmdBatch) -> Self {
        Self::from_batches(std::slice::from_ref(batch))
    }

    pub(crate) fn record_enqueue_attempt(self) -> u64 {
        record_cdc_trace(CdcEventPayload::MultiBatch {
            task_sequence: NOT_APPLICABLE,
            stage: MultiBatchStage::EnqueueAttempt,
            error_class: MultiBatchErrorClass::NotApplicable,
            region_id: NOT_APPLICABLE,
            batch_cdc_id: self.batch_cdc_id,
            current_cdc_id: NOT_APPLICABLE,
            batch_count: self.batch_count,
            command_count: self.command_count,
            first_index: self.first_index,
            last_index: self.last_index,
        })
        .unwrap_or(NOT_APPLICABLE)
    }

    pub(crate) fn record_task(self, task_sequence: u64, stage: MultiBatchStage) {
        record_cdc_trace(CdcEventPayload::MultiBatch {
            task_sequence,
            stage,
            error_class: MultiBatchErrorClass::NotApplicable,
            region_id: NOT_APPLICABLE,
            batch_cdc_id: self.batch_cdc_id,
            current_cdc_id: NOT_APPLICABLE,
            batch_count: self.batch_count,
            command_count: self.command_count,
            first_index: self.first_index,
            last_index: self.last_index,
        });
    }

    pub(crate) fn record_batch(
        self,
        task_sequence: u64,
        stage: MultiBatchStage,
        error_class: MultiBatchErrorClass,
        current_cdc_id: u64,
    ) {
        record_cdc_trace(CdcEventPayload::MultiBatch {
            task_sequence,
            stage,
            error_class,
            region_id: self.region_id,
            batch_cdc_id: self.batch_cdc_id,
            current_cdc_id,
            batch_count: self.batch_count,
            command_count: self.command_count,
            first_index: self.first_index,
            last_index: self.last_index,
        });
    }
}

#[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
#[derive(Clone, Copy)]
struct MinTsTraceMeta {
    task_sequence: u64,
}

#[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
impl MinTsTraceMeta {
    fn record_pd_result(
        pd_result: MinTsPdResult,
        pd_current_ts: TimeStamp,
        cm_min_lock_ts: Option<TimeStamp>,
        final_min_ts: TimeStamp,
    ) -> Self {
        let task_sequence = record_cdc_trace(CdcEventPayload::MinTs {
            task_sequence: NOT_APPLICABLE,
            stage: MinTsStage::PdResult,
            pd_result,
            tracker_state: MinTsTrackerState::NotApplicable,
            blocked_reason: MinTsBlockedReason::NotApplicable,
            region_id: NOT_APPLICABLE,
            downstream_id: NOT_APPLICABLE,
            conn_id: NOT_APPLICABLE,
            request_id: NOT_APPLICABLE,
            pd_current_ts: pd_current_ts.into_inner(),
            cm_min_lock_ts: cm_min_lock_ts.map(TimeStamp::into_inner),
            final_min_ts: final_min_ts.into_inner(),
            delegate_min_lock_ts: None,
            previous_advanced_to: NOT_APPLICABLE,
            computed_advanced_to: NOT_APPLICABLE,
            final_advanced_to: NOT_APPLICABLE,
        })
        .unwrap_or(NOT_APPLICABLE);
        MinTsTraceMeta { task_sequence }
    }

    fn record_task(self, stage: MinTsStage, blocked_reason: MinTsBlockedReason) {
        record_cdc_trace(CdcEventPayload::MinTs {
            task_sequence: self.task_sequence,
            stage,
            pd_result: MinTsPdResult::NotApplicable,
            tracker_state: MinTsTrackerState::NotApplicable,
            blocked_reason,
            region_id: NOT_APPLICABLE,
            downstream_id: NOT_APPLICABLE,
            conn_id: NOT_APPLICABLE,
            request_id: NOT_APPLICABLE,
            pd_current_ts: NOT_APPLICABLE,
            cm_min_lock_ts: None,
            final_min_ts: NOT_APPLICABLE,
            delegate_min_lock_ts: None,
            previous_advanced_to: NOT_APPLICABLE,
            computed_advanced_to: NOT_APPLICABLE,
            final_advanced_to: NOT_APPLICABLE,
        });
    }
}

fn handle_min_ts_schedule_result(
    result: Result<(), ScheduleError<Task>>,
    #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))] trace_meta: MinTsTraceMeta,
) {
    match result {
        Ok(()) => {
            #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
            trace_meta.record_task(MinTsStage::Enqueued, MinTsBlockedReason::NotApplicable);
        }
        Err(ScheduleError::Stopped(_)) => {
            #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
            trace_meta.record_task(
                MinTsStage::EnqueueFailed,
                MinTsBlockedReason::SchedulerStopped,
            );
        }
        Err(err @ ScheduleError::Full(_)) => {
            #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
            trace_meta.record_task(MinTsStage::EnqueueFailed, MinTsBlockedReason::SchedulerFull);
            panic!("cdc failed to schedule min ts event, error: {:?}", err);
        }
    }
}

#[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
pub(crate) fn trace_observe_id(observe_id: ObserveId) -> u64 {
    let mut hasher = DefaultHasher::new();
    observe_id.hash(&mut hasher);
    hasher.finish()
}

#[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DelegateErrorOrigin {
    Request,
    SinkData,
    SinkCdcExtra,
}

#[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
pub(crate) fn classify_delegate_error(
    error: &Error,
    origin: DelegateErrorOrigin,
) -> MultiBatchErrorClass {
    let is_request_error = match error {
        Error::Request(_) => true,
        Error::Other(_)
        | Error::Rocks(_)
        | Error::Io(_)
        | Error::Kv(_)
        | Error::Txn(_)
        | Error::Mvcc(_)
        | Error::EngineTraits(_)
        | Error::Sink(_)
        | Error::MemoryQuotaExceeded(_) => false,
    };
    match origin {
        DelegateErrorOrigin::Request if is_request_error => MultiBatchErrorClass::RequestError,
        DelegateErrorOrigin::Request => MultiBatchErrorClass::Other,
        DelegateErrorOrigin::SinkData => MultiBatchErrorClass::SinkData,
        DelegateErrorOrigin::SinkCdcExtra => MultiBatchErrorClass::SinkCdcExtra,
    }
}

pub enum Task {
    Register {
        request: ChangeDataRequest,
        downstream: Downstream,
    },
    Deregister(Deregister),
    OpenConn {
        conn: Conn,
    },
    MultiBatch {
        multi: Vec<CmdBatch>,
        old_value_cb: OldValueCallback,
        txn_file_loader: Option<TxnFileLoaderContext>,
        #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
        trace_task_sequence: u64,
    },
    MinTs {
        regions: Vec<u64>,
        min_ts: TimeStamp,
        current_ts: TimeStamp,
        #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
        trace_task_sequence: u64,
    },
    FinishScanLocks {
        observe_id: ObserveId,
        region: Region,
        locks: BTreeMap<Key, MiniLock>,
    },
    RegisterMinTsEvent {
        leader_resolver: LeadershipResolver,
        // The time at which the event actually occurred.
        event_time: Instant,
    },
    // The result of ChangeCmd should be returned from CDC Endpoint to ensure
    // the downstream switches to Normal after the previous commands was sunk.
    InitDownstream {
        region_id: u64,
        observe_id: ObserveId,
        downstream_id: DownstreamId,
        downstream_state: Arc<AtomicCell<DownstreamState>>,
        sink: crate::channel::Sink,
        build_resolver: Arc<AtomicBool>,
        // `incremental_scan_barrier` will be sent into `sink` to ensure all delta changes
        // are delivered to the downstream. And then incremental scan can start.
        incremental_scan_barrier: CdcEvent,
        cb: InitCallback,
    },
    TxnExtra(TxnExtra),
    Validate(Validate),
    ChangeConfig(ConfigChange),
    ScanFinished(ScanCompletion),
}

impl_display_as_debug!(Task);

impl fmt::Debug for Task {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut de = f.debug_struct("CdcTask");
        match self {
            Task::Register {
                ref request,
                ref downstream,
                ..
            } => de
                .field("type", &"register")
                .field("register request", request)
                .field("request", request)
                .field("id", &downstream.id)
                .field("conn_id", &downstream.conn_id)
                .finish(),
            Task::Deregister(deregister) => de
                .field("type", &"deregister")
                .field("deregister", deregister)
                .finish(),
            Task::OpenConn { ref conn } => de
                .field("type", &"open_conn")
                .field("conn_id", &conn.get_id())
                .finish(),
            Task::MultiBatch {
                multi,
                #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
                trace_task_sequence,
                ..
            } => {
                de.field("type", &"multi_batch")
                    .field("multi_batch", &multi.len());
                #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
                de.field("trace_task_sequence", trace_task_sequence);
                de.finish()
            }
            Task::MinTs {
                ref min_ts,
                ref current_ts,
                #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
                trace_task_sequence,
                ..
            } => {
                de.field("type", &"mit_ts")
                    .field("current_ts", current_ts)
                    .field("min_ts", min_ts);
                #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
                de.field("trace_task_sequence", trace_task_sequence);
                de.finish()
            }
            Task::FinishScanLocks {
                ref observe_id,
                ref region,
                ..
            } => de
                .field("type", &"finish_scan_locks")
                .field("observe_id", &observe_id)
                .field("region_id", &region.get_id())
                .finish(),
            Task::RegisterMinTsEvent { ref event_time, .. } => {
                de.field("event_time", &event_time).finish()
            }
            Task::InitDownstream {
                ref region_id,
                ref observe_id,
                ref downstream_id,
                ..
            } => de
                .field("type", &"init_downstream")
                .field("region_id", &region_id)
                .field("observe_id", &observe_id)
                .field("downstream", &downstream_id)
                .finish(),
            Task::TxnExtra(_) => de.field("type", &"txn_extra").finish(),
            Task::Validate(validate) => match validate {
                Validate::Region(region_id, _) => de.field("region_id", &region_id).finish(),
                Validate::OldValueCache(_) => de.finish(),
                Validate::UnresolvedRegion(_) => de.finish(),
            },
            Task::ChangeConfig(change) => de
                .field("type", &"change_config")
                .field("change", change)
                .finish(),
            Task::ScanFinished(ref completion) => de
                .field("type", &"scan_finished")
                .field("slot_kind", &completion.slot_kind())
                .field("region_id", &completion.region_id())
                .field("request_id", &completion.request_id())
                .finish(),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) struct ResolvedRegion {
    region_id: u64,
    resolved_ts: TimeStamp,
}

impl PartialOrd for ResolvedRegion {
    fn partial_cmp(&self, other: &Self) -> Option<CmpOrdering> {
        Some(self.cmp(other))
    }
}

impl Ord for ResolvedRegion {
    fn cmp(&self, other: &Self) -> CmpOrdering {
        self.resolved_ts.cmp(&other.resolved_ts)
    }
}

#[derive(Default, Debug)]
pub(crate) struct ResolvedRegionHeap {
    // BinaryHeap is max heap, so we reverse order to get a min heap.
    heap: BinaryHeap<Reverse<ResolvedRegion>>,
}

impl ResolvedRegionHeap {
    pub(crate) fn push(&mut self, region_id: u64, resolved_ts: TimeStamp) {
        self.heap.push(Reverse(ResolvedRegion {
            region_id,
            resolved_ts,
        }))
    }

    // Pop slow regions and the minimum resolved ts among them.
    fn pop(&mut self, count: usize) -> (TimeStamp, HashSet<u64>) {
        let mut min_resolved_ts = TimeStamp::max();
        let mut outliers = HashSet::with_capacity_and_hasher(count, Default::default());
        for _ in 0..count {
            if let Some(resolved_region) = self.heap.pop() {
                outliers.insert(resolved_region.0.region_id);
                if min_resolved_ts > resolved_region.0.resolved_ts {
                    min_resolved_ts = resolved_region.0.resolved_ts;
                }
            } else {
                break;
            }
        }
        (min_resolved_ts, outliers)
    }

    fn is_empty(&self) -> bool {
        self.heap.is_empty()
    }
}

#[derive(Default, Debug)]
pub(crate) struct Advance {
    // multiplexing means one region can be subscribed multiple times in one `Conn`,
    // in which case progresses are grouped by (ConnId, request_id).
    pub(crate) multiplexing: HashMap<(ConnId, RequestId), ResolvedRegionHeap>,

    pub(crate) scan_finished: usize,

    pub(crate) blocked_on_scan: usize,

    pub(crate) blocked_on_locks: usize,

    min_resolved_ts: u64,
    min_ts_region_id: u64,
}

impl Advance {
    fn emit_resolved_ts(&mut self, connections: &HashMap<ConnId, Conn>) {
        let handle_send_result = |conn: &Conn, res: Result<(), SendError>| match res {
            Ok(_) => {}
            Err(SendError::Disconnected) => {
                debug!("cdc send event failed, disconnected";
                        "conn_id" => ?conn.get_id(), "downstream" => ?conn.get_peer());
            }
            Err(SendError::Full) | Err(SendError::Congested) => {
                info!("cdc send event failed, full";
                        "conn_id" => ?conn.get_id(), "downstream" => ?conn.get_peer());
            }
        };

        let mut batch_min_resolved_ts = 0;
        let mut batch_min_ts_region_id = 0;
        let mut batch_send = |ts: u64, conn: &Conn, req_id: RequestId, regions: Vec<u64>| {
            if batch_min_resolved_ts == 0 || batch_min_resolved_ts > ts {
                batch_min_resolved_ts = ts;
                if !regions.is_empty() {
                    batch_min_ts_region_id = regions[0];
                }
            }

            let mut resolved_ts = ResolvedTs::default();
            resolved_ts.ts = ts;
            resolved_ts.request_id = req_id.0;
            *resolved_ts.mut_regions() = regions;

            #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
            let trace_region_id = resolved_ts
                .regions
                .first()
                .copied()
                .unwrap_or(NOT_APPLICABLE);
            #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
            let trace_region_count = u32::try_from(resolved_ts.regions.len()).unwrap_or(u32::MAX);
            let res = conn
                .get_sink()
                .unbounded_send(CdcEvent::ResolvedTs(resolved_ts), false);
            #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
            record_cdc_trace(CdcEventPayload::Sink {
                kind: SinkKind::Resolved,
                conn_id: conn.get_id().into_inner() as u64,
                request_id: req_id.0,
                region_id: trace_region_id,
                entry_count: trace_region_count,
                min_ts: ts,
                max_ts: ts,
                result: crate::channel::sink_result_for_trace(&res),
            });
            handle_send_result(conn, res);
        };

        let multiplexing = std::mem::take(&mut self.multiplexing)
            .into_iter()
            .map(|((a, b), c)| (a, b, c));
        for (conn_id, req_id, mut region_ts_heap) in multiplexing {
            let conn = connections.get(&conn_id).unwrap();
            let mut batch_count = 8;
            while !region_ts_heap.is_empty() {
                let (ts, regions) = region_ts_heap.pop(batch_count);
                batch_send(ts.into_inner(), conn, req_id, Vec::from_iter(regions));
                batch_count *= 4;
            }
        }
        self.min_resolved_ts = batch_min_resolved_ts;
        self.min_ts_region_id = batch_min_ts_region_id;
    }
}

pub struct Endpoint<T, S> {
    cluster_id: u64,

    capture_regions: HashMap<u64, Delegate>,
    connections: HashMap<ConnId, Conn>,
    scheduler: Scheduler<Task>,
    cdc_handle: T,
    observer: CdcObserver,

    pd_client: Arc<dyn PdClient>,
    timer: SteadyTimer,
    tso_worker: Runtime,
    store_meta: Arc<StdMutex<S>>,
    /// The concurrency manager for transactions. It's needed for CDC to check
    /// locks when calculating resolved_ts.
    concurrency_manager: ConcurrencyManager,

    config: CdcConfig,
    resolved_ts_config: ResolvedTsConfig,
    #[allow(dead_code)]
    api_version: ApiVersion,

    // Incremental scan stuffs.
    workers: Runtime,
    scan_scheduler: ScanScheduler<Initializer>,
    /// Whether deregistration may have left stopped scans in the scheduler
    /// queues.
    ///
    /// Full queue cleanup is batched and rate-limited by the metrics timer.
    queued_scan_cleanup_pending: bool,
    /// Whether a full queue cleanup may run before the next metrics timer tick.
    scan_queue_cleanup_available: bool,
    scan_speed_limiter: Limiter,
    fetch_speed_limiter: Limiter,
    max_scan_batch_bytes: usize,
    max_scan_batch_size: usize,
    incremental_scan_timeout: Duration,
    sink_memory_quota: Arc<MemoryQuota>,

    old_value_cache: OldValueCache,

    // Metrics and logging.
    current_ts: TimeStamp,
    min_resolved_ts: TimeStamp,
    min_ts_region_id: u64,
    resolved_region_count: usize,
    unresolved_region_count: usize,
}

impl<T: 'static + CdcHandle, S: StoreRegionMeta> Endpoint<T, S> {
    pub fn new(
        cluster_id: u64,
        config: &CdcConfig,
        resolved_ts_config: &ResolvedTsConfig,
        api_version: ApiVersion,
        pd_client: Arc<dyn PdClient>,
        scheduler: Scheduler<Task>,
        cdc_handle: T,
        observer: CdcObserver,
        store_meta: Arc<StdMutex<S>>,
        concurrency_manager: ConcurrencyManager,
        env: Arc<Environment>,
        security_mgr: Arc<SecurityManager>,
        sink_memory_quota: Arc<MemoryQuota>,
        local_file_gc_lifetime: Duration,
    ) -> Endpoint<T, S> {
        let workers = Builder::new_multi_thread()
            .thread_name("cdcwkr")
            .worker_threads(config.incremental_scan_threads)
            .with_sys_hooks()
            .build()
            .unwrap();
        let tso_worker = Builder::new_multi_thread()
            .thread_name("tso")
            .worker_threads(config.tso_worker_threads)
            .enable_time()
            .with_sys_hooks()
            .build()
            .unwrap();

        let scan_scheduler = ScanScheduler::new(
            config.incremental_scan_concurrency,
            config.emergency_high_slots,
            config.incremental_scan_concurrency_limit,
            is_scan_cancelled,
        );
        let old_value_cache = OldValueCache::new(config.old_value_cache_memory_quota);
        let scan_speed_limiter = Limiter::new(if config.incremental_scan_speed_limit.0 > 0 {
            config.incremental_scan_speed_limit.0 as f64
        } else {
            f64::INFINITY
        });
        let fetch_speed_limiter = Limiter::new(if config.incremental_fetch_speed_limit.0 > 0 {
            config.incremental_fetch_speed_limit.0 as f64
        } else {
            f64::INFINITY
        });

        CDC_SINK_CAP.set(sink_memory_quota.capacity() as i64);
        // For scan efficiency, the scan batch bytes should be around 1MB.
        let max_scan_batch_bytes = 1024 * 1024;
        // Assume 1KB per entry.
        let max_scan_batch_size = 1024;

        let region_read_progress = store_meta.lock().unwrap().region_read_progress().clone();
        let store_resolver_gc_interval = Duration::from_secs(60);
        let leader_resolver = LeadershipResolver::new(
            store_meta.lock().unwrap().store_id(),
            pd_client.clone(),
            env,
            security_mgr,
            region_read_progress,
            store_resolver_gc_interval,
        );
        let ep = Endpoint {
            cluster_id,

            capture_regions: HashMap::default(),
            connections: HashMap::default(),
            scheduler,
            cdc_handle,
            observer,

            pd_client,
            timer: SteadyTimer::default(),
            tso_worker,
            store_meta,
            concurrency_manager,

            config: config.clone(),
            resolved_ts_config: resolved_ts_config.clone(),
            api_version,

            workers,
            scan_scheduler,
            queued_scan_cleanup_pending: false,
            scan_queue_cleanup_available: true,
            scan_speed_limiter,
            fetch_speed_limiter,
            max_scan_batch_bytes,
            max_scan_batch_size,
            incremental_scan_timeout: incremental_scan_timeout(local_file_gc_lifetime),
            sink_memory_quota,

            old_value_cache,
            current_ts: TimeStamp::zero(),
            min_resolved_ts: TimeStamp::max(),
            min_ts_region_id: 0,
            resolved_region_count: 0,
            unresolved_region_count: 0,
        };
        ep.register_min_ts_event(leader_resolver, Instant::now());
        ep
    }

    fn on_change_cfg(&mut self, change: ConfigChange) {
        // Validate first.
        let mut validate_cfg = self.config.clone();
        if let Err(e) = validate_cfg.update(change) {
            warn!("cdc config update failed"; "error" => ?e);
            return;
        }
        if let Err(e) = validate_cfg.validate() {
            warn!("cdc config update failed"; "error" => ?e);
            return;
        }
        let change = self.config.diff(&validate_cfg);
        info!(
            "cdc config updated";
            "current_config" => ?self.config,
            "change" => ?change
        );
        // Update the config here. The following adjustments will all use the new
        // values.
        self.config.update(change.clone()).unwrap();

        // Maybe the cache will be lost due to smaller capacity,
        // but it is acceptable.
        if change.contains_key("old_value_cache_memory_quota") {
            self.old_value_cache
                .resize(self.config.old_value_cache_memory_quota);
        }

        // Maybe the limit will be exceeded for a while after concurrency becomes
        // smaller, but it is acceptable.
        if change.contains_key("incremental_scan_concurrency")
            || change.contains_key("incremental_scan_concurrency_limit")
            || change.contains_key("emergency_high_slots")
        {
            let tasks = self.scan_scheduler.reconfigure(
                self.config.incremental_scan_concurrency,
                self.config.emergency_high_slots,
                self.config.incremental_scan_concurrency_limit,
            );
            self.dispatch_scan_tasks(tasks);
        }

        if change.contains_key("sink_memory_quota") {
            self.sink_memory_quota
                .set_capacity(self.config.sink_memory_quota.0 as usize);
            CDC_SINK_CAP.set(self.sink_memory_quota.capacity() as i64);
        }

        if change.contains_key("incremental_scan_speed_limit") {
            let new_speed_limit = if self.config.incremental_scan_speed_limit.0 > 0 {
                self.config.incremental_scan_speed_limit.0 as f64
            } else {
                f64::INFINITY
            };

            self.scan_speed_limiter.set_speed_limit(new_speed_limit);
        }
        if change.contains_key("incremental_fetch_speed_limit") {
            let new_speed_limit = if self.config.incremental_fetch_speed_limit.0 > 0 {
                self.config.incremental_fetch_speed_limit.0 as f64
            } else {
                f64::INFINITY
            };

            self.fetch_speed_limiter.set_speed_limit(new_speed_limit);
        }
    }

    fn flush_scan_scheduler_metrics(&self) {
        let ScanSchedulerStats {
            low_queued,
            high_queued,
            normal_running,
            emergency_high_running,
            ..
        } = self.scan_scheduler.stats();
        CDC_SCAN_SCHEDULER_LOW_QUEUE_LENGTH.set(low_queued as i64);
        CDC_SCAN_SCHEDULER_HIGH_QUEUE_LENGTH.set(high_queued as i64);
        CDC_SCAN_SCHEDULER_NORMAL_RUNNING.set(normal_running as i64);
        CDC_SCAN_SCHEDULER_EMERGENCY_HIGH_RUNNING.set(emergency_high_running as i64);
    }

    fn dispatch_scan_tasks(&self, batch: DispatchBatch<Initializer>) {
        if batch.cancelled > 0 {
            CDC_SCAN_SCHEDULER_CANCELLED_TASKS
                .with_label_values(&["dispatch_ready"])
                .inc_by(batch.cancelled as u64);
        }
        for task in batch.tasks {
            self.spawn_scan_task(task);
        }
        self.flush_scan_scheduler_metrics();
    }

    fn spawn_scan_task(&self, task: DispatchedScanTask<Initializer>) {
        let DispatchedScanTask {
            payload,
            priority,
            queue_time,
            permit,
            admission,
        } = task;
        let region_id = payload.region_id;
        let request_id = payload.request_id.0;
        let slot_kind = permit.slot_kind();
        CDC_SCAN_SCHEDULER_DISPATCH_LATENCY_HISTOGRAM
            .with_label_values(&[priority.as_str(), slot_kind])
            .observe(queue_time.as_secs_f64());

        let scheduler = self.scheduler.clone();
        let cdc_handle = self.cdc_handle.clone();
        let completion = ScanCompletion::new(permit, region_id, request_id);
        let completion_guard = ScanTaskCompletionGuard::new(scheduler, completion, admission);
        self.workers.spawn(async move {
            let mut init = payload;
            let _completion_guard = completion_guard;
            CDC_SCAN_TASKS.with_label_values(&["total"]).inc();
            match init.initialize(cdc_handle).await {
                Ok(()) => {
                    CDC_SCAN_TASKS.with_label_values(&["finish"]).inc();
                }
                Err(e) => {
                    CDC_SCAN_TASKS.with_label_values(&["abort"]).inc();
                    warn!("cdc initialize fail: {}", e; "request_id" => ?init.request_id,
                        "region_id" => region_id, "conn_id" => ?init.conn_id);
                    init.deregister_downstream(e);
                }
            }
        });
    }

    fn on_scan_finished(&mut self, completion: ScanCompletion) {
        let slot_kind = completion.slot_kind();
        let region_id = completion.region_id();
        let request_id = completion.request_id();
        let tasks = self.scan_scheduler.complete(completion.into_permit());
        self.dispatch_scan_tasks(tasks);
        debug!("cdc scan finished";
            "slot_kind" => slot_kind,
            "region_id" => region_id,
            "request_id" => request_id);
    }

    fn release_stopped_queued_scan_tasks(&mut self) {
        if !self.queued_scan_cleanup_pending || !self.scan_queue_cleanup_available {
            return;
        }

        // Deregistration marks downstreams stopped before their queued scans
        // run. Batch their removal to avoid repeatedly scanning the full queues
        // during a deregistration storm.
        self.scan_queue_cleanup_available = false;
        let stopped_task_count = self.scan_scheduler.remove_cancelled_queued();
        self.queued_scan_cleanup_pending = false;
        if stopped_task_count == 0 {
            return;
        }

        CDC_SCAN_SCHEDULER_CANCELLED_TASKS
            .with_label_values(&["batch_cleanup"])
            .inc_by(stopped_task_count as u64);
        info!("cdc remove stopped queued scan tasks";
            "count" => stopped_task_count);
        self.flush_scan_scheduler_metrics();
    }

    pub fn set_max_scan_batch_size(&mut self, max_scan_batch_size: usize) {
        self.max_scan_batch_size = max_scan_batch_size;
    }

    fn deregister_downstream(
        &mut self,
        region_id: u64,
        downstream_id: DownstreamId,
        err: Option<Error>,
    ) -> bool {
        let mut delegate = match self.capture_regions.entry(region_id) {
            HashMapEntry::Vacant(_) => return false,
            HashMapEntry::Occupied(x) => x,
        };
        let result = delegate
            .get_mut()
            .unsubscribe_with_scan_cleanup(downstream_id, err);
        if result.delegate_empty {
            let observe_id = delegate.get().handle.id;
            delegate.remove();
            self.deregister_observe(region_id, observe_id);
        }
        result.may_have_queued_scan
    }

    fn deregister_observe(&mut self, region_id: u64, observe_id: ObserveId) {
        let oid = self.observer.unsubscribe_region(region_id, observe_id);
        assert!(
            oid.is_some(),
            "unsubscribe region {} failed, ObserveId {:?}",
            region_id,
            observe_id,
        );
    }

    fn on_deregister(&mut self, deregister: Deregister) {
        info!("cdc deregister"; "deregister" => ?deregister);
        fail_point!("cdc_before_handle_deregister", |_| {});
        let mut may_have_queued_scan = false;
        match deregister {
            Deregister::Conn(conn_id) => {
                if let Some(conn) = self.connections.remove(&conn_id) {
                    conn.iter_downstreams(|_, region_id, downstream_id, _| {
                        may_have_queued_scan |=
                            self.deregister_downstream(region_id, downstream_id, None);
                    });
                    CDC_CONNECTION_COUNT.dec();
                    info!("cdc connection deregistered"; "conn_id" => ?conn_id);
                }
            }
            Deregister::Request {
                conn_id,
                request_id,
            } => {
                if let Some(conn) = self.connections.get_mut(&conn_id) {
                    for (region_id, downstream) in conn.unsubscribe_request(request_id) {
                        let err = Some(Error::Other("region not found".into()));
                        may_have_queued_scan |=
                            self.deregister_downstream(region_id, downstream, err);
                    }
                }
            }
            Deregister::Region {
                conn_id,
                request_id,
                region_id,
            } => {
                if let Some(conn) = self.connections.get_mut(&conn_id) {
                    if let Some(downstream) = conn.unsubscribe(request_id, region_id) {
                        let err = Some(Error::Other("region not found".into()));
                        may_have_queued_scan |=
                            self.deregister_downstream(region_id, downstream, err);
                    }
                }
            }
            Deregister::Downstream {
                conn_id,
                request_id,
                region_id,
                downstream_id,
                err,
            } => {
                let conn = match self.connections.get_mut(&conn_id) {
                    Some(conn) => conn,
                    None => return,
                };
                if let Some(new_downstream_id) = conn.get_downstream(request_id, region_id) {
                    // To avoid ABA problem, we must check the unique DownstreamId.
                    if new_downstream_id == downstream_id {
                        conn.unsubscribe(request_id, region_id);
                        may_have_queued_scan |=
                            self.deregister_downstream(region_id, downstream_id, err);
                    }
                }
            }
            Deregister::Delegate {
                region_id,
                observe_id,
                err,
            } => {
                let mut delegate = match self.capture_regions.entry(region_id) {
                    HashMapEntry::Vacant(_) => return,
                    HashMapEntry::Occupied(x) => {
                        // To avoid ABA problem, we must check the unique ObserveId.
                        if x.get().handle.id != observe_id {
                            return;
                        }
                        x.remove()
                    }
                };
                may_have_queued_scan = delegate.stop_with_scan_cleanup(err);
                for downstream in delegate.downstreams() {
                    let request_id = downstream.req_id;
                    for conn in &mut self.connections.values_mut() {
                        conn.unsubscribe(request_id, region_id);
                    }
                }
                self.deregister_observe(region_id, delegate.handle.id);
            }
        }
        self.queued_scan_cleanup_pending |= may_have_queued_scan;
    }

    pub fn on_register(&mut self, mut request: ChangeDataRequest, mut downstream: Downstream) {
        let filter_loop = downstream.filter_loop;

        let region_id = request.region_id;
        let request_id = RequestId(request.request_id);
        let conn_id = downstream.conn_id;
        let downstream_id = downstream.id;
        let downstream_state = downstream.get_state();
        let scan_priority = scan_priority_from_request(&request);

        if !self.scan_scheduler.can_admit(scan_priority) && self.queued_scan_cleanup_pending {
            self.release_stopped_queued_scan_tasks();
        }

        // The connection can be deregistered by some internal errors. Clients will
        // always be notified by closing the GRPC server stream, so it's OK to drop
        // the task directly.
        let conn = match self.connections.get_mut(&conn_id) {
            Some(conn) => conn,
            None => {
                info!("cdc register region on an deregistered connection, ignore";
                    "region_id" => region_id,
                    "conn_id" => ?conn_id,
                    "req_id" => ?request_id,
                    "downstream_id" => ?downstream_id);
                return;
            }
        };
        downstream.set_sink(conn.get_sink().clone());

        // Check if the cluster id matches if supported.
        let request_cluster_id = request.get_header().get_cluster_id();
        if self.cluster_id != request_cluster_id {
            let mut err_event = EventError::default();
            let mut err = ErrorClusterIdMismatch::default();
            err.set_current(self.cluster_id);
            err.set_request(request_cluster_id);
            err_event.set_cluster_id_mismatch(err);

            let _ = downstream.sink_error_event(region_id, err_event);
            return;
        }

        if !self.scan_scheduler.can_admit(scan_priority) {
            let scan_task_count = self.scan_scheduler.stats().admitted();
            let scan_task_limit = self.scan_scheduler.admission_limit(scan_priority);
            debug!("cdc rejects registration, too many scan tasks";
                "region_id" => region_id,
                "conn_id" => ?conn_id,
                "req_id" => ?request_id,
                "priority" => scan_priority.as_str(),
                "scan_task_count" => scan_task_count,
                "scan_task_limit" => scan_task_limit,
                "incremental_scan_concurrency_limit" => self.config.incremental_scan_concurrency_limit,
                "emergency_high_slots" => self.config.emergency_high_slots,
            );
            // To avoid OOM (e.g., https://github.com/tikv/tikv/issues/16035),
            // TiKV needs to reject and return error immediately.
            let mut err_event = EventError::default();
            err_event.set_server_is_busy(new_server_is_busy(
                ServerIsBusyType::CdcIncrementalScan,
                "too many pending incremental scans",
            ));
            let _ = downstream.sink_error_event(region_id, err_event);
            return;
        }

        let txn_extra_op = match self.store_meta.lock().unwrap().reader(region_id) {
            Some(reader) => reader.txn_extra_op.clone(),
            None => {
                warn!("cdc register for a not found region"; "region_id" => region_id);
                let mut err_event = EventError::default();
                err_event.mut_region_not_found().region_id = region_id;
                let _ = downstream.sink_error_event(region_id, err_event);
                return;
            }
        };

        if conn
            .subscribe(request_id, region_id, downstream_id, downstream_state)
            .is_some()
        {
            let mut err_event = EventError::default();
            let mut err = ErrorDuplicateRequest::default();
            err.set_region_id(region_id);
            err_event.set_duplicate_request(err);
            let _ = downstream.sink_error_event(region_id, err_event);
            error!("cdc duplicate register";
                "region_id" => region_id,
                "conn_id" => ?conn_id,
                "req_id" => ?request_id,
                "downstream_id" => ?downstream_id);
            return;
        }

        let mut is_new_delegate = false;
        let delegate = match self.capture_regions.entry(region_id) {
            HashMapEntry::Occupied(e) => e.into_mut(),
            HashMapEntry::Vacant(e) => {
                is_new_delegate = true;
                e.insert(Delegate::new(
                    region_id,
                    self.sink_memory_quota.clone(),
                    txn_extra_op,
                ))
            }
        };

        let observed_range = downstream.observed_range.clone();
        let downstream_state = downstream.get_state();
        let sched = self.scheduler.clone();
        let scan_truncated = downstream.scan_truncated.clone();

        if let Err((err, downstream)) = delegate.subscribe(downstream) {
            let error_event = err.into_error_event(region_id);
            let _ = downstream.sink_error_event(region_id, error_event);
            conn.unsubscribe(request_id, region_id);
            if is_new_delegate {
                self.capture_regions.remove(&region_id);
            }
            return;
        }

        let observe_id = delegate.handle.id;
        if is_new_delegate {
            // The region has never been registered.
            // Subscribe the change events of the region.
            let old_observe_id = self.observer.subscribe_region(region_id, observe_id);
            assert!(
                old_observe_id.is_none(),
                "region {} must not be observed twice, old ObserveId {:?}, new ObserveId {:?}",
                region_id,
                old_observe_id,
                observe_id
            );
        };

        let init = Initializer {
            region_id,
            conn_id,
            request_id,
            checkpoint_ts: request.checkpoint_ts.into(),
            region_epoch: request.take_region_epoch(),

            build_resolver: Arc::new(Default::default()),
            observed_range,
            observe_handle: delegate.handle.clone(),
            downstream_id,
            downstream_state,
            scan_truncated,

            sched,
            sink: conn.get_sink().clone(),

            scan_speed_limiter: self.scan_speed_limiter.clone(),
            fetch_speed_limiter: self.fetch_speed_limiter.clone(),
            max_scan_batch_bytes: self.max_scan_batch_bytes,
            max_scan_batch_size: self.max_scan_batch_size,
            incremental_scan_timeout: self.incremental_scan_timeout,

            ts_filter_ratio: self.config.incremental_scan_ts_filter_ratio,
            filter_loop,
        };

        let tasks = self.scan_scheduler.enqueue(scan_priority, init);
        self.dispatch_scan_tasks(tasks);
        info!("cdc register region"; "priority" => scan_priority.as_str(),
            "downstream_id" => ?downstream_id, "region_id" => region_id,
            "request_id" => ?request_id, "conn_id" => ?conn_id);
    }

    pub fn on_multi_batch(
        &mut self,
        multi: Vec<CmdBatch>,
        old_value_cb: OldValueCallback,
        txn_file_loader: Option<TxnFileLoaderContext>,
        #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))] trace_task_sequence: u64,
    ) {
        let size = multi.iter().map(|b| b.size()).sum();
        self.sink_memory_quota.free(size);
        let mut statistics = Statistics::default();
        for batch in multi {
            #[cfg(feature = "failpoints")]
            let batch = {
                let mut batch = batch;
                if fail::eval("cdc_force_stale_multi_batch", |_| true).unwrap_or(false) {
                    batch.cdc_id = ObserveId::new();
                }
                batch
            };
            let region_id = batch.region_id;
            #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
            let trace_meta = MultiBatchTraceMeta::from_batch(&batch);
            let mut deregister = None;
            if let Some(delegate) = self.capture_regions.get_mut(&region_id) {
                #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
                let current_cdc_id = trace_observe_id(delegate.handle.id);
                if delegate.has_failed() {
                    // Skip the batch if the delegate has failed.
                    #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
                    trace_meta.record_batch(
                        trace_task_sequence,
                        MultiBatchStage::SkippedDelegateFailed,
                        MultiBatchErrorClass::NotApplicable,
                        current_cdc_id,
                    );
                    continue;
                }
                if batch.cdc_id != delegate.handle.id {
                    #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
                    trace_meta.record_batch(
                        trace_task_sequence,
                        MultiBatchStage::DiscardedStaleCdcId,
                        MultiBatchErrorClass::NotApplicable,
                        current_cdc_id,
                    );
                    continue;
                }
                #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
                let mut error_class = MultiBatchErrorClass::NotApplicable;
                if let Err(e) = delegate.on_batch(
                    batch,
                    #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
                    trace_task_sequence,
                    #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
                    &mut error_class,
                    &old_value_cb,
                    txn_file_loader.as_ref(),
                    &mut self.old_value_cache,
                    &mut statistics,
                ) {
                    #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
                    trace_meta.record_batch(
                        trace_task_sequence,
                        MultiBatchStage::DelegateError,
                        error_class,
                        current_cdc_id,
                    );
                    delegate.mark_failed();
                    // Delegate has error, deregister the delegate.
                    deregister = Some(Deregister::Delegate {
                        region_id,
                        observe_id: delegate.handle.id,
                        err: e,
                    });
                } else {
                    #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
                    trace_meta.record_batch(
                        trace_task_sequence,
                        MultiBatchStage::Applied,
                        MultiBatchErrorClass::NotApplicable,
                        current_cdc_id,
                    );
                }
            } else {
                #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
                trace_meta.record_batch(
                    trace_task_sequence,
                    MultiBatchStage::DroppedNoDelegate,
                    MultiBatchErrorClass::NotApplicable,
                    NOT_APPLICABLE,
                );
            }
            if let Some(deregister) = deregister {
                self.on_deregister(deregister);
            }
        }
        flush_oldvalue_stats(&statistics, TAG_DELTA_CHANGE);
    }

    fn finish_scan_locks(
        &mut self,
        observe_id: ObserveId,
        region: Region,
        locks: BTreeMap<Key, MiniLock>,
    ) {
        let region_id = region.get_id();
        match self.capture_regions.get_mut(&region_id) {
            None => {
                debug!("cdc region not found on region ready (finish scan locks)";
                    "region_id" => region.get_id());
            }
            Some(delegate) => {
                if delegate.handle.id != observe_id {
                    debug!("cdc stale region ready";
                        "region_id" => region.get_id(),
                        "observe_id" => ?observe_id,
                        "current_id" => ?delegate.handle.id);
                    return;
                }
                match delegate.finish_scan_locks(region, locks) {
                    Ok(fails) => {
                        let mut deregisters = Vec::new();
                        for (downstream, e) in fails {
                            deregisters.push(Deregister::Downstream {
                                conn_id: downstream.conn_id,
                                request_id: downstream.req_id,
                                region_id,
                                downstream_id: downstream.id,
                                err: Some(e),
                            });
                        }
                        // Deregister downstreams if there is any downstream fails to subscribe.
                        for deregister in deregisters {
                            self.on_deregister(deregister);
                        }
                    }
                    Err(e) => self.on_deregister(Deregister::Delegate {
                        region_id,
                        observe_id,
                        err: e,
                    }),
                }
            }
        }
    }

    fn on_min_ts(
        &mut self,
        regions: Vec<u64>,
        min_ts: TimeStamp,
        current_ts: TimeStamp,
        #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))] trace_task_sequence: u64,
    ) {
        self.current_ts = current_ts;
        self.min_resolved_ts = current_ts;

        let mut advance = Advance::default();
        for region_id in regions {
            if let Some(d) = self.capture_regions.get_mut(&region_id) {
                d.on_min_ts(
                    min_ts,
                    current_ts,
                    &mut advance,
                    #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
                    trace_task_sequence,
                );
            }
        }

        self.resolved_region_count = advance.scan_finished;
        self.unresolved_region_count = advance.blocked_on_scan;
        advance.emit_resolved_ts(&self.connections);
        self.min_resolved_ts = advance.min_resolved_ts.into();
        self.min_ts_region_id = advance.min_ts_region_id;
    }

    fn register_min_ts_event(&self, mut leader_resolver: LeadershipResolver, event_time: Instant) {
        // Try to keep advance resolved ts every `min_ts_interval`, thus
        // the actual wait interval = `min_ts_interval` - the last register min_ts event
        // time.
        let interval = self
            .config
            .min_ts_interval
            .0
            .checked_sub(event_time.saturating_elapsed());
        let timeout = self.timer.delay(interval.unwrap_or_default());
        let pd_client = self.pd_client.clone();
        let scheduler = self.scheduler.clone();
        let cdc_handle = self.cdc_handle.clone();
        let regions: Vec<u64> = self.capture_regions.keys().copied().collect();
        let cm: ConcurrencyManager = self.concurrency_manager.clone();
        let hibernate_regions_compatible = self.config.hibernate_regions_compatible;
        // We use channel to deliver leader_resolver in async block.
        let (leader_resolver_tx, leader_resolver_rx) = bounded(1);
        let advance_ts_interval = self.resolved_ts_config.advance_ts_interval.0;

        let fut = async move {
            let _ = timeout.compat().await;
            // Ignore get tso errors since we will retry every `min_ts_interval`.
            let min_ts_pd_result = get_min_tso_from_pd(pd_client.as_ref()).await;
            #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
            let trace_pd_result = if min_ts_pd_result.is_ok() {
                MinTsPdResult::Success
            } else {
                MinTsPdResult::Error
            };
            let min_ts_pd = min_ts_pd_result.unwrap_or_else(|err| {
                warn!("cdc get min tso failed"; "error" => ?err);
                TimeStamp::zero()
            });
            let mut min_ts = min_ts_pd;

            // Sync with concurrency manager so that it can work correctly when
            // optimizations like async commit is enabled.
            // Note: This step must be done before scheduling `Task::MinTs` task, and the
            // resolver must be checked in or after `Task::MinTs`' execution.
            cm.update_max_ts(min_ts, "cdc").unwrap();
            let min_mem_lock_ts = cm.global_min_lock_ts();
            if let Some(min_mem_lock_ts) = min_mem_lock_ts {
                if min_mem_lock_ts < min_ts {
                    min_ts = min_mem_lock_ts;
                }
            }
            #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
            let trace_meta = MinTsTraceMeta::record_pd_result(
                trace_pd_result,
                min_ts_pd,
                min_mem_lock_ts,
                min_ts,
            );

            let slow_timer = SlowTimer::default();
            defer!({
                slow_log!(T slow_timer, "cdc resolve region leadership");
                if let Ok(leader_resolver) = leader_resolver_rx.try_recv() {
                    match scheduler.schedule(Task::RegisterMinTsEvent {
                        leader_resolver,
                        event_time: Instant::now(),
                    }) {
                        Ok(_) | Err(ScheduleError::Stopped(_)) => (),
                        // Must schedule `RegisterMinTsEvent` event otherwise resolved ts can not
                        // advance normally.
                        Err(err) => panic!("failed to register min ts event, error: {:?}", err),
                    }
                } else {
                    // During shutdown, tso runtime drops future immediately,
                    // leader_resolver may be lost when this future drops before
                    // delivering leader_resolver.
                    warn!("cdc leader resolver is lost, are we shutdown?");
                }
            });

            // Check region peer leadership, make sure they are leaders.
            let regions = if hibernate_regions_compatible {
                CDC_RESOLVED_TS_ADVANCE_METHOD.set(1);
                leader_resolver
                    .resolve(regions, min_ts, Some(advance_ts_interval))
                    .await
            } else {
                CDC_RESOLVED_TS_ADVANCE_METHOD.set(0);
                resolve_by_raft(regions, min_ts, cdc_handle).await
            };
            leader_resolver_tx.send(leader_resolver).unwrap();
            if regions.is_empty() {
                #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
                trace_meta.record_task(MinTsStage::Blocked, MinTsBlockedReason::NoRegions);
            } else {
                let schedule_result = scheduler.schedule(Task::MinTs {
                    regions,
                    min_ts,
                    current_ts: min_ts_pd,
                    #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
                    trace_task_sequence: trace_meta.task_sequence,
                });
                handle_min_ts_schedule_result(
                    schedule_result,
                    #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
                    trace_meta,
                );
            }
        };
        self.tso_worker.spawn(fut);
    }

    fn on_open_conn(&mut self, conn: Conn) {
        self.connections.insert(conn.get_id(), conn);
        CDC_CONNECTION_COUNT.inc();
    }
}

impl<T: 'static + CdcHandle, S: StoreRegionMeta + Send> Runnable for Endpoint<T, S> {
    type Task = Task;

    fn run(&mut self, task: Task) {
        debug!("cdc run task"; "task" => %task);

        match task {
            Task::MinTs {
                regions,
                min_ts,
                current_ts,
                #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
                trace_task_sequence,
            } => {
                #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
                MinTsTraceMeta {
                    task_sequence: trace_task_sequence,
                }
                .record_task(MinTsStage::Dequeued, MinTsBlockedReason::NotApplicable);
                self.on_min_ts(
                    regions,
                    min_ts,
                    current_ts,
                    #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
                    trace_task_sequence,
                )
            }
            Task::Register {
                request,
                downstream,
            } => self.on_register(request, downstream),
            Task::FinishScanLocks {
                observe_id,
                region,
                locks,
            } => self.finish_scan_locks(observe_id, region, locks),
            Task::Deregister(deregister) => self.on_deregister(deregister),
            Task::MultiBatch {
                multi,
                old_value_cb,
                txn_file_loader,
                #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
                trace_task_sequence,
            } => {
                fail_point!("cdc_before_handle_multi_batch", |_| {});
                #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
                MultiBatchTraceMeta::from_batches(&multi)
                    .record_task(trace_task_sequence, MultiBatchStage::Dequeued);
                self.on_multi_batch(
                    multi,
                    old_value_cb,
                    txn_file_loader,
                    #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
                    trace_task_sequence,
                )
            }
            Task::OpenConn { conn } => self.on_open_conn(conn),
            Task::RegisterMinTsEvent {
                leader_resolver,
                event_time,
            } => self.register_min_ts_event(leader_resolver, event_time),
            Task::InitDownstream {
                region_id,
                observe_id,
                downstream_id,
                downstream_state,
                sink,
                build_resolver,
                incremental_scan_barrier,
                cb,
            } => {
                match self.capture_regions.get_mut(&region_id) {
                    Some(delegate) if delegate.handle.id == observe_id => {
                        if delegate.init_lock_tracker() {
                            build_resolver.store(true, Ordering::Release);
                        }
                    }
                    _ => return,
                }
                if let Err(e) = sink.unbounded_send(incremental_scan_barrier, true) {
                    warn!("cdc failed to schedule barrier for delta before delta scan";
                        "error" => ?e,
                        "downstream_id" => ?downstream_id,
                        "region_id" => region_id);
                    return;
                }
                if on_init_downstream(&downstream_state) {
                    info!("cdc downstream starts to initialize";
                        "downstream_id" => ?downstream_id, "region_id" => region_id);
                } else {
                    warn!("cdc downstream fails to initialize: canceled";
                        "downstream_id" => ?downstream_id,
                        "region_id" => region_id,);
                }
                cb();
            }
            Task::TxnExtra(txn_extra) => {
                let size = txn_extra.size();
                for (k, v) in txn_extra.old_values {
                    self.old_value_cache.insert(k, v);
                }
                self.sink_memory_quota.free(size);
            }
            Task::Validate(validate) => match validate {
                Validate::Region(region_id, validate) => {
                    validate(self.capture_regions.get(&region_id));
                }
                Validate::OldValueCache(validate) => {
                    validate(&self.old_value_cache);
                }
                Validate::UnresolvedRegion(validate) => {
                    validate(self.unresolved_region_count);
                }
            },
            Task::ChangeConfig(change) => self.on_change_cfg(change),
            Task::ScanFinished(completion) => self.on_scan_finished(completion),
        }
    }
}

impl<T: 'static + CdcHandle, S: StoreRegionMeta + Send> RunnableWithTimer for Endpoint<T, S> {
    fn on_timeout(&mut self) {
        self.scan_queue_cleanup_available = true;
        self.release_stopped_queued_scan_tasks();
        CDC_CAPTURED_REGION_COUNT.set(self.capture_regions.len() as i64);
        CDC_REGION_RESOLVE_STATUS_GAUGE_VEC
            .with_label_values(&["unresolved"])
            .set(self.unresolved_region_count as _);
        CDC_REGION_RESOLVE_STATUS_GAUGE_VEC
            .with_label_values(&["resolved"])
            .set(self.resolved_region_count as _);
        self.flush_scan_scheduler_metrics();

        if self.min_resolved_ts != TimeStamp::max() {
            CDC_MIN_RESOLVED_TS_REGION.set(self.min_ts_region_id as i64);
            CDC_MIN_RESOLVED_TS.set(self.min_resolved_ts.physical() as i64);
            CDC_MIN_RESOLVED_TS_LAG.set(
                self.current_ts
                    .physical()
                    .saturating_sub(self.min_resolved_ts.physical()) as i64,
            );
            CDC_RESOLVED_TS_GAP_HISTOGRAM.observe(
                self.current_ts
                    .physical()
                    .saturating_sub(self.min_resolved_ts.physical()) as f64
                    / 1000f64,
            );
        }
        self.min_resolved_ts = TimeStamp::max();
        self.current_ts = TimeStamp::max();
        self.min_ts_region_id = 0;

        self.old_value_cache.flush_metrics();
        CDC_SINK_BYTES.set(self.sink_memory_quota.in_use() as i64);
    }

    fn get_interval(&self) -> Duration {
        // Currently there is only one timeout for CDC.
        Duration::from_millis(METRICS_FLUSH_INTERVAL)
    }
}

pub struct CdcTxnExtraScheduler {
    scheduler: Scheduler<Task>,
    memory_quota: Arc<MemoryQuota>,
}

impl CdcTxnExtraScheduler {
    pub fn new(scheduler: Scheduler<Task>, memory_quota: Arc<MemoryQuota>) -> CdcTxnExtraScheduler {
        CdcTxnExtraScheduler {
            scheduler,
            memory_quota,
        }
    }
}

impl TxnExtraScheduler for CdcTxnExtraScheduler {
    fn schedule(&self, txn_extra: TxnExtra) {
        let size = txn_extra.size();
        if let Err(e) = self.memory_quota.alloc(size) {
            CDC_DROP_TXN_EXTRA_TASKS_COUNT.inc();
            debug!("cdc schedule txn extra failed on alloc memory quota";
                "in_use" => self.memory_quota.in_use(), "err" => ?e);
            return;
        }
        if let Err(e) = self.scheduler.schedule(Task::TxnExtra(txn_extra)) {
            error!("cdc schedule txn extra failed"; "err" => ?e);
        }
    }
}

#[cfg(test)]
pub mod tests {
    #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
    use std::panic::AssertUnwindSafe;
    use std::{
        ops::{Deref, DerefMut},
        sync::{Arc, Mutex},
    };

    use futures::executor::block_on;
    use kvengine::test_engine::{TestEngine, new_test_engine_api_v2};
    #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
    use kvproto::{
        cdcpb::{Event, EventEntries, EventRow},
        kvrpcpb::ExtraOp as TxnExtraOp,
        metapb::RegionEpoch,
        raft_cmdpb::{CmdType, PutRequest, RaftCmdRequest, Request},
    };
    use kvproto::{
        cdcpb::{Event_oneof_event, Header},
        errorpb::Error as ErrorHeader,
    };
    #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
    use protobuf::Message;
    #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
    use raftstore::coprocessor::{Cmd, CmdBatch, CmdObserveInfo, ObserveHandle};
    use raftstore::store::fsm::ChangeObserver;
    use rfstore::{
        errors::{Error as RfStoreError, Result as RaftStoreResult},
        router::{CdcRaftRouter, RaftRouter, RaftRouterReceiver},
        store::{ReadDelegate, StoreMeta, StoreMsg},
    };
    use test_pd_client::TestPdClient;
    use tikv::server::DEFAULT_CLUSTER_ID;
    use tikv_kv::BTreeEngine;
    use tikv_util::{
        config::{ReadableDuration, ReadableSize},
        worker::{ReceiverWrapper, dummy_scheduler},
    };
    #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
    use trace_event::cdc_trace::{
        ApplyRowKind, CdcEventPayload, DelegateLockAction, KeyIdentity, LockTrackerPhase,
        MinTsBlockedReason, MinTsPdResult, MinTsStage, MinTsTrackerState, MultiBatchStage,
        NOT_APPLICABLE, SinkKind, SinkResult, drain_sorted, set_cdc_trace_recorder,
    };
    #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
    use txn_types::{Lock, LockType, Write, WriteType};

    use super::*;
    use crate::{
        channel,
        delegate::{ObservedRange, post_init_downstream},
        recv_timeout,
    };

    pub fn api_v2_key(raw_key: &[u8]) -> Vec<u8> {
        use api_version::ApiV2;
        let mut key = Vec::with_capacity(raw_key.len() + 4);
        let keyspace = ApiV2::get_keyspace_prefix_by_id(1);
        key.extend(&keyspace);
        key.extend(raw_key);
        key
    }

    #[derive(Clone)]
    pub struct MockCdcRaftRouter {
        router: CdcRaftRouter<RaftRouter>,
        regions: Arc<Mutex<Vec<u64>>>,
    }

    impl MockCdcRaftRouter {
        pub fn new(router: RaftRouter) -> Self {
            Self {
                router: CdcRaftRouter(router),
                regions: Arc::default(),
            }
        }

        pub fn add_region(&self, id: u64, _cap: usize) {
            self.regions.lock().unwrap().push(id);
        }
    }

    impl CdcHandle for MockCdcRaftRouter {
        fn capture_change(
            &self,
            region_id: u64,
            region_epoch: kvproto::metapb::RegionEpoch,
            change_observer: ChangeObserver,
            callback: rfstore::store::Callback,
        ) -> RaftStoreResult<()> {
            if !self.regions.lock().unwrap().contains(&region_id) {
                return Err(RfStoreError::RegionNotFound(region_id, None));
            }
            self.router
                .capture_change(region_id, region_epoch, change_observer, callback)
        }

        fn check_leadership(
            &self,
            region_id: u64,
            callback: rfstore::store::Callback,
        ) -> RaftStoreResult<()> {
            self.router.check_leadership(region_id, callback)
        }
    }

    struct TestEndpointSuite {
        // The order must ensure `endpoint` be dropped before other fields.
        endpoint: Endpoint<MockCdcRaftRouter, StoreMeta>,
        cdc_handle: MockCdcRaftRouter,
        task_rx: ReceiverWrapper<Task>,
        raft_rx: RaftRouterReceiver,
        #[allow(dead_code)]
        store_rx: tikv_util::mpsc::Receiver<StoreMsg>,
        leader_resolver: Option<LeadershipResolver>,
        #[allow(dead_code)]
        kv_engine: TestEngine,
    }

    impl TestEndpointSuite {
        fn add_region(&mut self, region_id: u64, cap: usize) {
            self.cdc_handle.add_region(region_id, cap);
            self.add_local_reader(region_id);
        }

        fn add_local_reader(&self, region_id: u64) {
            let store_meta = self.store_meta.lock().unwrap();
            let readers = store_meta.readers.pin();
            readers.insert(region_id, Arc::new(ReadDelegate::mock(region_id)));
        }

        fn recv_task_draining_scan_finished(&mut self, timeout: Duration) -> Task {
            loop {
                let task = self.task_rx.recv_timeout(timeout).unwrap().unwrap();
                if matches!(task, Task::ScanFinished(_)) {
                    // Tests drive the endpoint manually while scan workers still
                    // enqueue cleanup tasks through the scheduler.
                    self.run(task);
                    continue;
                }
                return task;
            }
        }
    }

    impl Deref for TestEndpointSuite {
        type Target = Endpoint<MockCdcRaftRouter, StoreMeta>;
        fn deref(&self) -> &Self::Target {
            &self.endpoint
        }
    }

    impl DerefMut for TestEndpointSuite {
        fn deref_mut(&mut self) -> &mut Self::Target {
            &mut self.endpoint
        }
    }

    fn mock_endpoint(
        cfg: &CdcConfig,
        engine: Option<BTreeEngine>,
        api_version: ApiVersion,
    ) -> TestEndpointSuite {
        mock_endpoint_with_pd_client(
            cfg,
            engine,
            api_version,
            Arc::new(TestPdClient::new(0, true)),
        )
    }

    fn mock_endpoint_with_pd_client(
        cfg: &CdcConfig,
        _engine: Option<BTreeEngine>,
        api_version: ApiVersion,
        pd_client: Arc<TestPdClient>,
    ) -> TestEndpointSuite {
        let (task_sched, task_rx) = dummy_scheduler();
        let (raft_tx, raft_rx) = rfstore::raft_router_peer_channel(0);
        let (store_tx, store_rx) = tikv_util::mpsc::unbounded();
        let raft_router = RaftRouter::new(raft_tx, store_tx);
        let cdc_handle = MockCdcRaftRouter::new(raft_router.clone());
        let mut store_meta = StoreMeta::new(0);
        store_meta.store_id = Some(1);

        let env = Arc::new(Environment::new(1));
        let region_read_progress = store_meta.region_read_progress.clone();
        let security_mgr = Arc::new(SecurityManager::default());
        let store_resolver_gc_interval = Duration::from_secs(60);
        let leader_resolver = LeadershipResolver::new(
            1,
            pd_client.clone(),
            env.clone(),
            security_mgr.clone(),
            region_read_progress,
            store_resolver_gc_interval,
        );

        let memory_quota = Arc::new(MemoryQuota::new(usize::MAX));
        let (kv_engine, _) = new_test_engine_api_v2();
        let ep = Endpoint::new(
            DEFAULT_CLUSTER_ID,
            cfg,
            &ResolvedTsConfig::default(),
            api_version,
            pd_client,
            task_sched.clone(),
            cdc_handle.clone(),
            CdcObserver::new(task_sched, memory_quota.clone(), kv_engine.engine.clone()),
            Arc::new(StdMutex::new(store_meta)),
            ConcurrencyManager::new_for_test(1.into()),
            env,
            security_mgr,
            memory_quota,
            rfstore::store::Config::default().local_file_gc_timeout.0,
        );

        TestEndpointSuite {
            endpoint: ep,
            cdc_handle,
            task_rx,
            raft_rx,
            store_rx,
            leader_resolver: Some(leader_resolver),
            kv_engine,
        }
    }

    #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
    fn run_min_ts_round_without_regions(suite: &mut TestEndpointSuite) {
        let leader_resolver = suite.leader_resolver.take().unwrap();
        suite.run(Task::RegisterMinTsEvent {
            leader_resolver,
            event_time: Instant::now(),
        });
        let scheduled = suite
            .task_rx
            .recv_timeout(Duration::from_secs(1))
            .unwrap()
            .unwrap();
        assert!(matches!(scheduled, Task::RegisterMinTsEvent { .. }));
    }

    #[test]
    fn test_scan_priority_from_request() {
        let mut request = ChangeDataRequest::default();
        assert_eq!(scan_priority_from_request(&request), ScanPriority::Low);

        request.set_scan_priority(CdcpbScanPriority::ScanPriorityLow);
        assert_eq!(scan_priority_from_request(&request), ScanPriority::Low);

        request.set_scan_priority(CdcpbScanPriority::ScanPriorityHigh);
        assert_eq!(scan_priority_from_request(&request), ScanPriority::High);
    }

    #[test]
    fn test_scan_task_completion_guard_returns_permit() {
        let (scheduler, mut task_rx) = dummy_scheduler();
        let mut scan_scheduler = ScanScheduler::new(1, 0, 1, |_| false);
        let mut tasks = scan_scheduler.enqueue(ScanPriority::Low, ()).tasks;
        let DispatchedScanTask {
            permit, admission, ..
        } = tasks.pop().unwrap();

        let guard =
            ScanTaskCompletionGuard::new(scheduler, ScanCompletion::new(permit, 11, 22), admission);
        drop(guard);
        assert_eq!(scan_scheduler.stats().admitted(), 0);

        match task_rx
            .recv_timeout(Duration::from_millis(100))
            .unwrap()
            .unwrap()
        {
            Task::ScanFinished(completion) => {
                assert_eq!(completion.slot_kind(), "normal");
                assert_eq!(completion.region_id(), 11);
                assert_eq!(completion.request_id(), 22);
                assert!(
                    scan_scheduler
                        .complete(completion.into_permit())
                        .tasks
                        .is_empty()
                );
                assert_eq!(scan_scheduler.stats().normal_running, 0);
            }
            other => panic!("unexpected task {:?}", other),
        }
    }

    #[test]
    fn test_incremental_scan_timeout_uses_two_thirds_of_local_file_gc_lifetime() {
        assert_eq!(
            incremental_scan_timeout(Duration::from_secs(30)),
            Duration::from_secs(20)
        );
    }

    #[test]
    fn test_change_endpoint_cfg() {
        let cfg = CdcConfig::default();
        let mut suite = mock_endpoint(&cfg, None, ApiVersion::V2);
        let ep = &mut suite.endpoint;

        // Modify min_ts_interval and hibernate_regions_compatible.
        {
            let mut updated_cfg = cfg.clone();
            {
                // Update it to 0, this will be an invalid change and will be lost.
                updated_cfg.min_ts_interval = ReadableDuration::secs(0);
            }
            let diff = cfg.diff(&updated_cfg);
            ep.run(Task::ChangeConfig(diff));
            assert_eq!(ep.config.min_ts_interval, ReadableDuration::secs(1));
            assert_eq!(ep.config.hibernate_regions_compatible, false);

            {
                // update fields.
                updated_cfg.min_ts_interval = ReadableDuration::secs(100);
                updated_cfg.hibernate_regions_compatible = false
            }
            let diff = cfg.diff(&updated_cfg);
            ep.run(Task::ChangeConfig(diff));
            assert_eq!(ep.config.min_ts_interval, ReadableDuration::secs(100));
            assert_eq!(ep.config.hibernate_regions_compatible, false);
        }

        // Modify old_value_cache_memory_quota.
        {
            let mut updated_cfg = cfg.clone();
            {
                updated_cfg.old_value_cache_memory_quota = ReadableSize::mb(1024);
            }
            let diff = cfg.diff(&updated_cfg);

            assert_eq!(
                ep.config.old_value_cache_memory_quota,
                ReadableSize::mb(512)
            );
            assert_eq!(
                ep.old_value_cache.capacity(),
                ReadableSize::mb(512).0 as usize
            );
            ep.run(Task::ChangeConfig(diff));
            assert_eq!(
                ep.config.old_value_cache_memory_quota,
                ReadableSize::mb(1024)
            );
            assert_eq!(
                ep.old_value_cache.capacity(),
                ReadableSize::mb(1024).0 as usize
            );
        }

        // Modify incremental_scan_concurrency.
        {
            let mut updated_cfg = cfg.clone();
            {
                // Update it to be smaller than incremental_scan_threads,
                // which will be an invalid change and will modified to
                // incremental_scan_threads.
                updated_cfg.incremental_scan_concurrency = 2;
            }
            let diff = cfg.diff(&updated_cfg);
            ep.run(Task::ChangeConfig(diff));
            assert_eq!(ep.config.incremental_scan_concurrency, 4);
            assert_eq!(ep.scan_scheduler.stats().normal_slots, 4);
            assert_eq!(ep.scan_scheduler.stats().emergency_high_slots, 1);

            {
                // Correct update.
                updated_cfg.incremental_scan_concurrency = 8;
            }
            let diff = cfg.diff(&updated_cfg);
            ep.run(Task::ChangeConfig(diff));
            assert_eq!(ep.config.incremental_scan_concurrency, 8);
            assert_eq!(ep.scan_scheduler.stats().normal_slots, 8);
            assert_eq!(ep.scan_scheduler.stats().emergency_high_slots, 1);

            {
                // Disable the emergency slot without changing normal scan slots.
                updated_cfg.emergency_high_slots = 0;
            }
            let diff = cfg.diff(&updated_cfg);
            ep.run(Task::ChangeConfig(diff));
            assert_eq!(ep.config.incremental_scan_concurrency, 8);
            assert_eq!(ep.config.emergency_high_slots, 0);
            assert_eq!(ep.scan_scheduler.stats().normal_slots, 8);
            assert_eq!(ep.scan_scheduler.stats().emergency_high_slots, 0);
        }

        // Modify sink_memory_quota.
        {
            let mut updated_cfg = cfg.clone();
            {
                updated_cfg.sink_memory_quota = ReadableSize::mb(1024);
            }
            let diff = cfg.diff(&updated_cfg);

            assert_eq!(ep.sink_memory_quota.capacity(), isize::MAX as usize);
            ep.run(Task::ChangeConfig(diff));
            assert_eq!(ep.config.sink_memory_quota, ReadableSize::mb(1024));
            assert_eq!(
                ep.sink_memory_quota.capacity(),
                ReadableSize::mb(1024).0 as usize
            );
        }

        // Modify incremental_scan_speed_limit.
        {
            let mut updated_cfg = cfg.clone();
            {
                updated_cfg.incremental_scan_speed_limit = ReadableSize::mb(1024);
            }
            let diff = cfg.diff(&updated_cfg);

            assert_eq!(
                ep.config.incremental_scan_speed_limit,
                ReadableSize::mb(128)
            );
            assert!(
                (ep.scan_speed_limiter.speed_limit() - ReadableSize::mb(128).0 as f64).abs()
                    < f64::EPSILON
            );
            ep.run(Task::ChangeConfig(diff));
            assert_eq!(
                ep.config.incremental_scan_speed_limit,
                ReadableSize::mb(1024)
            );
            assert!(
                (ep.scan_speed_limiter.speed_limit() - ReadableSize::mb(1024).0 as f64).abs()
                    < f64::EPSILON
            );
        }

        // Modify incremental_fetch_speed_limit.
        {
            let mut updated_cfg = cfg.clone();
            {
                updated_cfg.incremental_fetch_speed_limit = ReadableSize::mb(2048);
            }
            let diff = cfg.diff(&updated_cfg);

            assert_eq!(
                ep.config.incremental_fetch_speed_limit,
                ReadableSize::mb(512)
            );
            assert!(
                (ep.fetch_speed_limiter.speed_limit() - ReadableSize::mb(512).0 as f64).abs()
                    < f64::EPSILON
            );
            ep.run(Task::ChangeConfig(diff));
            assert_eq!(
                ep.config.incremental_fetch_speed_limit,
                ReadableSize::mb(2048)
            );
            assert!(
                (ep.fetch_speed_limiter.speed_limit() - ReadableSize::mb(2048).0 as f64).abs()
                    < f64::EPSILON
            );
        }
    }

    #[test]
    #[ignore = "currently, the router is unbounded, so it can't be filled"]
    fn test_raftstore_is_busy() {
        let quota = Arc::new(MemoryQuota::new(usize::MAX));
        let (tx, _rx) = channel::channel(ConnId::default(), 1, quota);
        let mut suite = mock_endpoint(&CdcConfig::default(), None, ApiVersion::V1);

        // Fill the channel.
        suite.add_region(1 /* region id */, 1 /* cap */);
        // suite.fill_raft_rx(1);
        let conn = Conn::new(ConnId::default(), tx, String::new());
        let conn_id = conn.get_id();
        suite.run(Task::OpenConn { conn });

        let mut req_header = Header::default();
        req_header.set_cluster_id(0);
        let mut req = ChangeDataRequest::default();
        req.set_region_id(1);
        let region_epoch = req.get_region_epoch().clone();
        let downstream = Downstream::new(
            "".to_string(),
            region_epoch,
            RequestId(0),
            conn_id,
            false,
            ObservedRange::default(),
        );
        suite.run(Task::Register {
            request: req,
            downstream,
        });
        assert_eq!(suite.endpoint.capture_regions.len(), 1);

        for _ in 0..5 {
            if let Ok(Some(Task::Deregister(Deregister::Downstream {
                err: Some(Error::Request(err)),
                ..
            }))) = suite.task_rx.recv_timeout(Duration::from_secs(1))
            {
                assert!(!err.has_server_is_busy());
            }
        }
    }

    #[test]
    fn test_register() {
        let cfg = CdcConfig {
            min_ts_interval: ReadableDuration(Duration::from_secs(60)),
            ..Default::default()
        };
        let mut suite = mock_endpoint(&cfg, None, ApiVersion::V1);
        suite.add_region(1, 100);
        let quota = Arc::new(MemoryQuota::new(usize::MAX));
        let (tx, mut rx) = channel::channel(ConnId::default(), 1, quota);
        let mut rx = rx.drain();

        let conn = Conn::new(ConnId::default(), tx, String::new());
        let conn_id = conn.get_id();
        suite.run(Task::OpenConn { conn });

        let mut req_header = Header::default();
        req_header.set_cluster_id(0);
        let mut req = ChangeDataRequest::default();
        req.set_region_id(1);
        req.set_request_id(1);
        let region_epoch = req.get_region_epoch().clone();
        let downstream = Downstream::new(
            "".to_string(),
            region_epoch.clone(),
            RequestId(1),
            conn_id,
            false,
            ObservedRange::default(),
        );
        suite.run(Task::Register {
            request: req.clone(),
            downstream,
        });
        assert_eq!(suite.endpoint.capture_regions.len(), 1);
        suite
            .task_rx
            .recv_timeout(Duration::from_millis(100))
            .unwrap_err();

        // duplicate request error.
        req.set_request_id(1);
        let downstream = Downstream::new(
            "".to_string(),
            region_epoch,
            RequestId(1),
            conn_id,
            false,
            ObservedRange::default(),
        );
        suite.run(Task::Register {
            request: req.clone(),
            downstream,
        });
        let cdc_event = channel::recv_timeout(&mut rx, Duration::from_millis(500))
            .unwrap()
            .unwrap();
        if let CdcEvent::Event(mut e) = cdc_event.0 {
            assert_eq!(e.region_id, 1);
            assert_eq!(e.request_id, 1);
            let event = e.event.take().unwrap();
            match event {
                Event_oneof_event::Error(err) => {
                    assert!(err.has_duplicate_request());
                }
                other => panic!("unknown event {:?}", other),
            }
        } else {
            panic!("unknown cdc event {:?}", cdc_event);
        }
        assert_eq!(suite.endpoint.capture_regions.len(), 1);
        suite
            .task_rx
            .recv_timeout(Duration::from_millis(100))
            .unwrap_err();

        // The first scan task of a region is initiated in register, and when it
        // fails, it should send a deregister region task, otherwise the region
        // delegate does not have resolver.
        //
        // Test non-exist region in raft router.
        let mut req = ChangeDataRequest::default();
        req.set_region_id(100);
        req.set_request_id(1);
        let region_epoch = req.get_region_epoch().clone();
        let downstream = Downstream::new(
            "".to_string(),
            region_epoch.clone(),
            RequestId(1),
            conn_id,
            false,
            ObservedRange::default(),
        );
        suite.add_local_reader(100);
        suite.run(Task::Register {
            request: req.clone(),
            downstream,
        });
        // Region 100 is inserted into capture_regions.
        assert_eq!(suite.endpoint.capture_regions.len(), 2);
        let task = suite.recv_task_draining_scan_finished(Duration::from_millis(100));
        match task {
            Task::Deregister(Deregister::Delegate { region_id, err, .. }) => {
                assert_eq!(region_id, 100);
                assert!(matches!(err, Error::Request(_)), "{:?}", err);
            }
            other => panic!("unexpected task {:?}", other),
        }

        // Test errors on CaptureChange message.
        req.set_region_id(101);
        req.set_request_id(1);
        suite.add_region(101, 100);
        let downstream = Downstream::new(
            "".to_string(),
            region_epoch,
            RequestId(1),
            conn_id,
            false,
            ObservedRange::default(),
        );
        suite.run(Task::Register {
            request: req,
            downstream,
        });

        // Drop CaptureChange message, it should cause scan task failure.
        let timeout = Duration::from_millis(100);
        // because all raft msg shares the same channel in rfstore, we should drain msg
        // for all regions.
        for id in [1, 101] {
            let (rid, _) = suite.raft_rx.recv_timeout(timeout).unwrap();
            assert_eq!(rid, id);
            assert_eq!(suite.endpoint.capture_regions.len(), 3);
            let task = suite.recv_task_draining_scan_finished(timeout);
            match task {
                Task::Deregister(Deregister::Downstream { region_id, err, .. }) => {
                    assert_eq!(region_id, id);
                    assert!(matches!(err, Some(Error::Other(_))), "{:?}", err);
                }
                other => panic!("unexpected task {:?}", other),
            }
        }
    }

    #[test]
    fn test_too_many_scan_tasks() {
        let cfg = CdcConfig {
            min_ts_interval: ReadableDuration(Duration::from_secs(60)),
            incremental_scan_concurrency: 1,
            incremental_scan_concurrency_limit: 1,
            ..Default::default()
        };
        let mut suite = mock_endpoint(&cfg, None, ApiVersion::V1);

        // Pause scan task runtime.
        suite.endpoint.workers = Builder::new_multi_thread()
            .worker_threads(1)
            .build()
            .unwrap();
        let (pause_tx, pause_rx) = std::sync::mpsc::channel::<()>();
        suite.endpoint.workers.spawn(async move {
            let _ = pause_rx.recv();
        });

        suite.add_region(1, 100);
        let quota = Arc::new(MemoryQuota::new(usize::MAX));
        let (tx, mut rx) = channel::channel(ConnId::default(), 1, quota);
        let mut rx = rx.drain();

        let conn = Conn::new(ConnId::default(), tx, String::new());
        let conn_id = conn.get_id();
        suite.run(Task::OpenConn { conn });

        let mut req_header = Header::default();
        req_header.set_cluster_id(0);
        let mut req = ChangeDataRequest::default();
        req.set_region_id(1);
        req.set_request_id(1);
        let region_epoch = req.get_region_epoch().clone();
        let downstream = Downstream::new(
            "".to_string(),
            region_epoch.clone(),
            RequestId(1),
            conn_id,
            false,
            ObservedRange::default(),
        );
        suite.run(Task::Register {
            request: req.clone(),
            downstream,
        });
        assert_eq!(suite.endpoint.capture_regions.len(), 1);

        // Test too many scan tasks error.
        req.set_request_id(2);
        let downstream = Downstream::new(
            "".to_string(),
            region_epoch,
            RequestId(2),
            conn_id,
            false,
            ObservedRange::default(),
        );
        suite.run(Task::Register {
            request: req.clone(),
            downstream,
        });
        let cdc_event = channel::recv_timeout(&mut rx, Duration::from_millis(500))
            .unwrap()
            .unwrap();
        if let CdcEvent::Event(mut e) = cdc_event.0 {
            assert_eq!(e.region_id, 1);
            assert_eq!(e.request_id, 2);
            let event = e.event.take().unwrap();
            match event {
                Event_oneof_event::Error(err) => {
                    assert!(err.has_server_is_busy());
                }
                other => panic!("unknown event {:?}", other),
            }
        } else {
            panic!("unknown cdc event {:?}", cdc_event);
        }

        drop(pause_tx);
    }

    #[test]
    fn test_high_scan_uses_emergency_admission_when_normal_limit_is_full() {
        let cfg = CdcConfig {
            min_ts_interval: ReadableDuration(Duration::from_secs(60)),
            incremental_scan_concurrency: 1,
            incremental_scan_concurrency_limit: 1,
            emergency_high_slots: 1,
            ..Default::default()
        };
        let mut suite = mock_endpoint(&cfg, None, ApiVersion::V1);

        // Pause scan workers so admitted tasks stay running from the scheduler's view.
        suite.endpoint.workers = Builder::new_multi_thread()
            .worker_threads(1)
            .build()
            .unwrap();
        let (pause_tx, pause_rx) = std::sync::mpsc::channel::<()>();
        suite.endpoint.workers.spawn(async move {
            let _ = pause_rx.recv();
        });

        suite.add_region(1, 100);
        let quota = Arc::new(MemoryQuota::new(usize::MAX));
        let (tx, mut rx) = channel::channel(ConnId::default(), 1, quota);
        let mut rx = rx.drain();

        let conn = Conn::new(ConnId::default(), tx, String::new());
        let conn_id = conn.get_id();
        suite.run(Task::OpenConn { conn });

        let region_epoch = kvproto::metapb::RegionEpoch::default();
        let mut low_req = ChangeDataRequest::default();
        low_req.set_region_id(1);
        low_req.set_request_id(1);
        let downstream = Downstream::new(
            "".to_string(),
            region_epoch.clone(),
            RequestId(1),
            conn_id,
            false,
            ObservedRange::default(),
        );
        suite.run(Task::Register {
            request: low_req,
            downstream,
        });
        assert_eq!(suite.endpoint.scan_scheduler.stats().normal_running, 1);

        let mut high_req = ChangeDataRequest::default();
        high_req.set_region_id(1);
        high_req.set_request_id(2);
        high_req.set_scan_priority(CdcpbScanPriority::ScanPriorityHigh);
        let downstream = Downstream::new(
            "".to_string(),
            region_epoch,
            RequestId(2),
            conn_id,
            false,
            ObservedRange::default(),
        );
        suite.run(Task::Register {
            request: high_req,
            downstream,
        });

        assert_eq!(suite.endpoint.scan_scheduler.stats().admitted(), 2);
        assert_eq!(
            suite.endpoint.scan_scheduler.stats().emergency_high_running,
            1
        );
        channel::recv_timeout(&mut rx, Duration::from_millis(100)).unwrap_err();

        drop(pause_tx);
    }

    #[test]
    fn test_stale_deregister_does_not_schedule_scan_cleanup() {
        let cfg = CdcConfig {
            min_ts_interval: ReadableDuration(Duration::from_secs(60)),
            ..Default::default()
        };
        let mut suite = mock_endpoint(&cfg, None, ApiVersion::V1);
        let quota = Arc::new(MemoryQuota::new(usize::MAX));
        let (tx, _rx) = channel::channel(ConnId::default(), 1, quota);
        let conn = Conn::new(ConnId::default(), tx, String::new());
        let conn_id = conn.get_id();
        suite.run(Task::OpenConn { conn });

        let request_id = RequestId(1);
        let current_downstream_id = DownstreamId::new();
        suite
            .endpoint
            .connections
            .get_mut(&conn_id)
            .unwrap()
            .subscribe(
                request_id,
                1,
                current_downstream_id,
                Arc::new(AtomicCell::new(DownstreamState::Uninitialized)),
            );

        suite.run(Task::Deregister(Deregister::Downstream {
            conn_id,
            request_id,
            region_id: 1,
            downstream_id: DownstreamId::new(),
            err: None,
        }));

        assert!(!suite.endpoint.queued_scan_cleanup_pending);
    }

    #[test]
    fn test_stopped_queued_scan_cleanup_releases_admission() {
        let cfg = CdcConfig {
            min_ts_interval: ReadableDuration(Duration::from_secs(60)),
            incremental_scan_concurrency: 1,
            incremental_scan_concurrency_limit: 2,
            emergency_high_slots: 0,
            ..Default::default()
        };
        let mut suite = mock_endpoint(&cfg, None, ApiVersion::V1);

        // Pause scan workers so the second registration remains queued.
        suite.endpoint.workers = Builder::new_multi_thread()
            .worker_threads(1)
            .build()
            .unwrap();
        let (pause_tx, pause_rx) = std::sync::mpsc::channel::<()>();
        suite.endpoint.workers.spawn(async move {
            let _ = pause_rx.recv();
        });

        suite.add_region(1, 100);
        let quota = Arc::new(MemoryQuota::new(usize::MAX));
        let (tx, _rx) = channel::channel(ConnId::default(), 1, quota);

        let conn = Conn::new(ConnId::default(), tx, String::new());
        let conn_id = conn.get_id();
        suite.run(Task::OpenConn { conn });

        let region_epoch = kvproto::metapb::RegionEpoch::default();
        for request_id in [1, 2] {
            let mut req = ChangeDataRequest::default();
            req.set_region_id(1);
            req.set_request_id(request_id);
            let downstream = Downstream::new(
                "".to_string(),
                region_epoch.clone(),
                RequestId(request_id),
                conn_id,
                false,
                ObservedRange::default(),
            );
            suite.run(Task::Register {
                request: req,
                downstream,
            });
        }
        assert_eq!(suite.endpoint.scan_scheduler.stats().admitted(), 2);

        suite.run(Task::Deregister(Deregister::Region {
            conn_id,
            request_id: RequestId(2),
            region_id: 1,
        }));
        assert!(suite.endpoint.queued_scan_cleanup_pending);
        assert_eq!(suite.endpoint.scan_scheduler.stats().admitted(), 2);
        assert_eq!(suite.endpoint.scan_scheduler.stats().low_queued, 1);

        suite.endpoint.on_timeout();
        assert!(!suite.endpoint.queued_scan_cleanup_pending);
        assert!(!suite.endpoint.scan_queue_cleanup_available);
        assert_eq!(suite.endpoint.scan_scheduler.stats().admitted(), 1);
        assert_eq!(suite.endpoint.scan_scheduler.stats().low_queued, 0);

        let mut req = ChangeDataRequest::default();
        req.set_region_id(1);
        req.set_request_id(2);
        let downstream = Downstream::new(
            "".to_string(),
            region_epoch.clone(),
            RequestId(2),
            conn_id,
            false,
            ObservedRange::default(),
        );
        suite.run(Task::Register {
            request: req,
            downstream,
        });
        suite.run(Task::Deregister(Deregister::Region {
            conn_id,
            request_id: RequestId(2),
            region_id: 1,
        }));
        assert!(suite.endpoint.queued_scan_cleanup_pending);
        assert_eq!(suite.endpoint.scan_scheduler.stats().admitted(), 2);
        assert_eq!(suite.endpoint.scan_scheduler.stats().low_queued, 1);

        let mut req = ChangeDataRequest::default();
        req.set_region_id(1);
        req.set_request_id(3);
        let downstream = Downstream::new(
            "".to_string(),
            region_epoch.clone(),
            RequestId(3),
            conn_id,
            false,
            ObservedRange::default(),
        );
        suite.run(Task::Register {
            request: req,
            downstream,
        });
        assert!(suite.endpoint.queued_scan_cleanup_pending);
        assert_eq!(suite.endpoint.scan_scheduler.stats().admitted(), 2);
        assert_eq!(suite.endpoint.scan_scheduler.stats().low_queued, 1);

        suite.endpoint.on_timeout();
        assert!(!suite.endpoint.queued_scan_cleanup_pending);
        assert!(!suite.endpoint.scan_queue_cleanup_available);
        assert_eq!(suite.endpoint.scan_scheduler.stats().admitted(), 1);
        assert_eq!(suite.endpoint.scan_scheduler.stats().low_queued, 0);

        let mut req = ChangeDataRequest::default();
        req.set_region_id(1);
        req.set_request_id(3);
        let downstream = Downstream::new(
            "".to_string(),
            region_epoch,
            RequestId(3),
            conn_id,
            false,
            ObservedRange::default(),
        );
        suite.run(Task::Register {
            request: req,
            downstream,
        });
        assert_eq!(suite.endpoint.scan_scheduler.stats().admitted(), 2);
        assert_eq!(suite.endpoint.scan_scheduler.stats().normal_running, 1);
        assert_eq!(suite.endpoint.scan_scheduler.stats().low_queued, 1);

        drop(pause_tx);
    }

    #[test]
    fn test_min_ts_uses_pd_tso() {
        let sleep_interval = Duration::from_secs(1);
        let cfg = CdcConfig {
            min_ts_interval: ReadableDuration(sleep_interval),
            ..Default::default()
        };
        let pd_client = Arc::new(TestPdClient::new(0, true));
        pd_client.set_tso(TimeStamp::compose(1 << 45, 0));
        let start_ts = block_on(pd_client.get_tso()).unwrap();
        let mut suite = mock_endpoint_with_pd_client(&cfg, None, ApiVersion::V2, pd_client.clone());
        let leader_resolver = suite.leader_resolver.take().unwrap();
        suite.run(Task::RegisterMinTsEvent {
            leader_resolver,
            event_time: Instant::now(),
        });
        suite
            .task_rx
            .recv_timeout(Duration::from_millis(1500))
            .unwrap()
            .unwrap();
        let end_ts = block_on(pd_client.get_tso()).unwrap();
        assert!(end_ts.into_inner() > start_ts.next().into_inner()); // may trigger more than once.
    }

    #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
    #[test]
    fn test_cdc_trace_min_ts_pd_zero_has_no_enqueue_without_regions() {
        let _guard = CDC_TRACE_TEST_SERIAL.lock().unwrap();
        set_cdc_trace_recorder(4096);
        let pd_client = Arc::new(TestPdClient::new(0, true));
        pd_client.set_group_tso(0, 0);
        let cfg = CdcConfig {
            min_ts_interval: ReadableDuration(Duration::ZERO),
            ..Default::default()
        };
        let mut suite = mock_endpoint_with_pd_client(&cfg, None, ApiVersion::V2, pd_client);
        run_min_ts_round_without_regions(&mut suite);

        let events = drain_sorted();
        let pd_result = events
            .iter()
            .find(|event| {
                matches!(
                    event.payload,
                    CdcEventPayload::MinTs {
                        stage: MinTsStage::PdResult,
                        pd_result: MinTsPdResult::Success,
                        tracker_state: MinTsTrackerState::NotApplicable,
                        blocked_reason: MinTsBlockedReason::NotApplicable,
                        pd_current_ts: 0,
                        cm_min_lock_ts: None,
                        final_min_ts: 0,
                        ..
                    }
                )
            })
            .unwrap();
        assert!(!events.iter().any(|event| matches!(
            event.payload,
            CdcEventPayload::MinTs {
                stage: MinTsStage::Enqueued,
                ..
            }
        )));
        assert!(events.iter().any(|event| matches!(
            event.payload,
            CdcEventPayload::MinTs {
                task_sequence,
                stage: MinTsStage::Blocked,
                blocked_reason: MinTsBlockedReason::NoRegions,
                ..
            } if task_sequence == pd_result.sequence
        )));
        set_cdc_trace_recorder(0);
    }

    #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
    #[test]
    fn test_cdc_trace_min_ts_pd_error_records_zero() {
        let _guard = CDC_TRACE_TEST_SERIAL.lock().unwrap();
        set_cdc_trace_recorder(4096);
        let pd_client = Arc::new(TestPdClient::new(0, true));
        pd_client.trigger_tso_failure();
        let cfg = CdcConfig {
            min_ts_interval: ReadableDuration(Duration::ZERO),
            ..Default::default()
        };
        let mut suite = mock_endpoint_with_pd_client(&cfg, None, ApiVersion::V2, pd_client);
        run_min_ts_round_without_regions(&mut suite);

        assert!(drain_sorted().into_iter().any(|event| matches!(
            event.payload,
            CdcEventPayload::MinTs {
                stage: MinTsStage::PdResult,
                pd_result: MinTsPdResult::Error,
                pd_current_ts: 0,
                cm_min_lock_ts: None,
                final_min_ts: 0,
                ..
            }
        )));
        set_cdc_trace_recorder(0);
    }

    #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
    #[test]
    fn test_cdc_trace_min_ts_cm_clamp_follows_max_ts_update() {
        let _guard = CDC_TRACE_TEST_SERIAL.lock().unwrap();
        set_cdc_trace_recorder(4096);
        let pd_client = Arc::new(TestPdClient::new(0, true));
        pd_client.set_group_tso(0, 100);
        let cfg = CdcConfig {
            min_ts_interval: ReadableDuration(Duration::ZERO),
            ..Default::default()
        };
        let mut suite = mock_endpoint_with_pd_client(&cfg, None, ApiVersion::V2, pd_client);
        let key = Key::from_raw(b"todo7-cm-clamp");
        let lock_guard = block_on(suite.concurrency_manager.lock_key(&key));
        lock_guard.with_lock(|lock| {
            *lock = Some(Lock::new(
                LockType::Put,
                key.to_raw().unwrap(),
                TimeStamp::from(50),
                0,
                None,
                TimeStamp::zero(),
                1,
                TimeStamp::from(50),
            ));
        });
        run_min_ts_round_without_regions(&mut suite);

        assert_eq!(suite.concurrency_manager.max_ts(), TimeStamp::from(100));
        assert!(drain_sorted().into_iter().any(|event| matches!(
            event.payload,
            CdcEventPayload::MinTs {
                stage: MinTsStage::PdResult,
                pd_result: MinTsPdResult::Success,
                pd_current_ts: 100,
                cm_min_lock_ts: Some(50),
                final_min_ts: 50,
                ..
            }
        )));
        drop(lock_guard);
        set_cdc_trace_recorder(0);
    }

    #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
    #[test]
    fn test_cdc_trace_min_ts_scheduler_stopped_and_full() {
        let _guard = CDC_TRACE_TEST_SERIAL.lock().unwrap();
        set_cdc_trace_recorder(8192);
        let stopped_meta = MinTsTraceMeta::record_pd_result(
            MinTsPdResult::Success,
            TimeStamp::from(200),
            None,
            TimeStamp::from(200),
        );
        let (stopped_scheduler, stopped_rx) = dummy_scheduler();
        drop(stopped_rx);
        let stopped_result = stopped_scheduler.schedule(Task::MinTs {
            regions: vec![70_101],
            min_ts: TimeStamp::from(200),
            current_ts: TimeStamp::from(200),
            trace_task_sequence: stopped_meta.task_sequence,
        });
        handle_min_ts_schedule_result(stopped_result, stopped_meta);

        let full_meta = MinTsTraceMeta::record_pd_result(
            MinTsPdResult::Success,
            TimeStamp::from(300),
            None,
            TimeStamp::from(300),
        );
        let (full_scheduler, _full_rx) = dummy_scheduler();
        for region_id in 71_000..72_000 {
            full_scheduler
                .schedule(Task::MinTs {
                    regions: vec![region_id],
                    min_ts: TimeStamp::from(300),
                    current_ts: TimeStamp::from(300),
                    trace_task_sequence: NOT_APPLICABLE,
                })
                .unwrap();
        }
        let full_result = full_scheduler.schedule(Task::MinTs {
            regions: vec![72_000],
            min_ts: TimeStamp::from(300),
            current_ts: TimeStamp::from(300),
            trace_task_sequence: full_meta.task_sequence,
        });
        assert!(
            std::panic::catch_unwind(AssertUnwindSafe(|| {
                handle_min_ts_schedule_result(full_result, full_meta);
            }))
            .is_err()
        );

        let events = drain_sorted();
        assert!(events.iter().any(|event| matches!(
            event.payload,
            CdcEventPayload::MinTs {
                task_sequence,
                stage: MinTsStage::EnqueueFailed,
                blocked_reason: MinTsBlockedReason::SchedulerStopped,
                ..
            } if task_sequence == stopped_meta.task_sequence
        )));
        assert!(events.iter().any(|event| matches!(
            event.payload,
            CdcEventPayload::MinTs {
                task_sequence,
                stage: MinTsStage::EnqueueFailed,
                blocked_reason: MinTsBlockedReason::SchedulerFull,
                ..
            } if task_sequence == full_meta.task_sequence
        )));
        set_cdc_trace_recorder(0);
    }

    #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
    #[test]
    fn test_cdc_trace_min_ts_correlates_pd_task_and_downstream_advance() {
        let _guard = CDC_TRACE_TEST_SERIAL.lock().unwrap();
        set_cdc_trace_recorder(4096);
        let mut suite = mock_endpoint(&CdcConfig::default(), None, ApiVersion::V2);
        let region_id = 70_201;
        let request_id = RequestId(70_202);
        let conn_id = ConnId::new();
        let (sink, _sink_rx) = channel::channel(conn_id, 1, Arc::new(MemoryQuota::new(usize::MAX)));
        suite.run(Task::OpenConn {
            conn: Conn::new(conn_id, sink, String::new()),
        });
        let mut delegate = Delegate::new(
            region_id,
            suite.sink_memory_quota.clone(),
            Default::default(),
        );
        assert!(delegate.init_lock_tracker());
        let mut region = Region::default();
        region.set_id(region_id);
        delegate.finish_scan_locks(region, BTreeMap::new()).unwrap();
        let downstream = Downstream::new(
            String::new(),
            RegionEpoch::default(),
            request_id,
            conn_id,
            false,
            ObservedRange::default(),
        );
        let downstream_id = downstream.id.trace_id();
        on_init_downstream(&downstream.get_state());
        post_init_downstream(&downstream.get_state());
        delegate.subscribe(downstream).unwrap();
        suite.capture_regions.insert(region_id, delegate);
        drain_sorted();

        let trace_meta = MinTsTraceMeta::record_pd_result(
            MinTsPdResult::Success,
            TimeStamp::from(500),
            None,
            TimeStamp::from(500),
        );
        let schedule_result = suite.scheduler.schedule(Task::MinTs {
            regions: vec![region_id],
            min_ts: TimeStamp::from(500),
            current_ts: TimeStamp::from(500),
            trace_task_sequence: trace_meta.task_sequence,
        });
        handle_min_ts_schedule_result(schedule_result, trace_meta);
        let task = suite
            .task_rx
            .recv_timeout(Duration::from_secs(1))
            .unwrap()
            .unwrap();
        suite.run(task);

        let events = drain_sorted();
        let stages: Vec<_> = events
            .iter()
            .filter_map(|event| match event.payload {
                CdcEventPayload::MinTs {
                    task_sequence: NOT_APPLICABLE,
                    stage: MinTsStage::PdResult,
                    ..
                } if event.sequence == trace_meta.task_sequence => Some(MinTsStage::PdResult),
                CdcEventPayload::MinTs {
                    task_sequence,
                    stage,
                    ..
                } if task_sequence == trace_meta.task_sequence => Some(stage),
                _ => None,
            })
            .collect();
        assert_eq!(
            stages,
            vec![
                MinTsStage::PdResult,
                MinTsStage::Enqueued,
                MinTsStage::Dequeued,
                MinTsStage::Advanced,
            ]
        );
        assert!(events.iter().any(|event| matches!(
            event.payload,
            CdcEventPayload::MinTs {
                task_sequence,
                stage: MinTsStage::Advanced,
                tracker_state: MinTsTrackerState::Ready,
                blocked_reason: MinTsBlockedReason::NotApplicable,
                region_id: 70_201,
                downstream_id: event_downstream_id,
                conn_id: event_conn_id,
                request_id: 70_202,
                pd_current_ts: 500,
                final_min_ts: 500,
                delegate_min_lock_ts: None,
                previous_advanced_to: 0,
                computed_advanced_to: 500,
                final_advanced_to: 500,
                ..
            } if task_sequence == trace_meta.task_sequence
                && event_downstream_id == downstream_id
                && event_conn_id == conn_id.into_inner() as u64
        )));
        set_cdc_trace_recorder(0);
    }

    #[test]
    #[ignore = "we do not support feature gate anymore"]
    fn test_feature_gate() {
        let cfg = CdcConfig {
            min_ts_interval: ReadableDuration(Duration::from_secs(60)),
            ..Default::default()
        };
        let mut suite = mock_endpoint(&cfg, None, ApiVersion::V1);
        suite.add_region(1, 100);

        let quota = Arc::new(MemoryQuota::new(usize::MAX));
        let (tx, mut rx) = channel::channel(ConnId::default(), 1, quota);
        let mut rx = rx.drain();
        let mut region = Region::default();
        region.set_id(1);
        let conn = Conn::new(ConnId::default(), tx, String::new());
        let conn_id = conn.get_id();
        suite.run(Task::OpenConn { conn });

        let mut req_header = Header::default();
        req_header.set_cluster_id(0);
        let mut req = ChangeDataRequest::default();
        req.set_region_id(1);
        let region_epoch = req.get_region_epoch().clone();
        let downstream = Downstream::new(
            "".to_string(),
            region_epoch.clone(),
            RequestId(0),
            conn_id,
            false,
            ObservedRange::default(),
        );
        downstream.get_state().store(DownstreamState::Normal);
        suite.run(Task::Register {
            request: req.clone(),
            downstream,
        });
        let observe_id = suite.endpoint.capture_regions[&1].handle.id;
        suite
            .capture_regions
            .get_mut(&1)
            .unwrap()
            .init_lock_tracker();
        suite.finish_scan_locks(observe_id, region.clone(), Default::default());
        suite.run(Task::MinTs {
            regions: vec![1],
            min_ts: TimeStamp::from(1),
            current_ts: TimeStamp::zero(),
            #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
            trace_task_sequence: NOT_APPLICABLE,
        });
        let cdc_event = channel::recv_timeout(&mut rx, Duration::from_millis(500))
            .unwrap()
            .unwrap();
        if let CdcEvent::ResolvedTs(r) = cdc_event.0 {
            assert_eq!(r.regions, vec![1]);
            assert_eq!(r.ts, 1);
        } else {
            panic!("unknown cdc event {:?}", cdc_event);
        }

        // Register region 2 to the conn.
        req.set_region_id(2);
        let downstream = Downstream::new(
            "".to_string(),
            region_epoch.clone(),
            RequestId(0),
            conn_id,
            false,
            ObservedRange::default(),
        );
        downstream.get_state().store(DownstreamState::Normal);
        suite.add_region(2, 100);
        suite.run(Task::Register {
            request: req.clone(),
            downstream,
        });
        region.set_id(2);
        let observe_id = suite.endpoint.capture_regions[&2].handle.id;
        suite
            .capture_regions
            .get_mut(&2)
            .unwrap()
            .init_lock_tracker();
        suite.finish_scan_locks(observe_id, region, Default::default());
        suite.run(Task::MinTs {
            regions: vec![1, 2],
            min_ts: TimeStamp::from(2),
            current_ts: TimeStamp::zero(),
            #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
            trace_task_sequence: NOT_APPLICABLE,
        });
        let cdc_event = channel::recv_timeout(&mut rx, Duration::from_millis(500))
            .unwrap()
            .unwrap();
        if let CdcEvent::ResolvedTs(mut r) = cdc_event.0 {
            r.regions.as_mut_slice().sort_unstable();
            assert_eq!(r.regions, vec![1, 2]);
            assert_eq!(r.ts, 2);
        } else {
            panic!("unknown cdc event {:?}", cdc_event);
        }

        // Register region 3 to another conn which is not support batch resolved ts.
        let quota = Arc::new(MemoryQuota::new(usize::MAX));
        let (tx, mut rx2) = channel::channel(ConnId::default(), 1, quota);
        let mut rx2 = rx2.drain();
        let mut region = Region::default();
        region.set_id(3);
        let conn = Conn::new(ConnId::default(), tx, String::new());
        let conn_id = conn.get_id();
        suite.run(Task::OpenConn { conn });

        req.set_region_id(3);
        req.set_request_id(3);
        let downstream = Downstream::new(
            "".to_string(),
            region_epoch,
            RequestId(3),
            conn_id,
            false,
            ObservedRange::default(),
        );
        downstream.get_state().store(DownstreamState::Normal);
        suite.add_region(3, 100);
        suite.run(Task::Register {
            request: req,
            downstream,
        });
        region.set_id(3);
        let observe_id = suite.endpoint.capture_regions[&3].handle.id;
        suite
            .capture_regions
            .get_mut(&3)
            .unwrap()
            .init_lock_tracker();
        suite.finish_scan_locks(observe_id, region, Default::default());
        suite.run(Task::MinTs {
            regions: vec![1, 2, 3],
            min_ts: TimeStamp::from(3),
            current_ts: TimeStamp::zero(),
            #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
            trace_task_sequence: NOT_APPLICABLE,
        });
        let cdc_event = channel::recv_timeout(&mut rx, Duration::from_millis(500))
            .unwrap()
            .unwrap();
        if let CdcEvent::ResolvedTs(mut r) = cdc_event.0 {
            r.regions.as_mut_slice().sort_unstable();
            // Region 3 resolved ts must not be send to the first conn when
            // batch resolved ts is enabled.
            assert_eq!(r.regions, vec![1, 2]);
            assert_eq!(r.ts, 3);
        } else {
            panic!("unknown cdc event {:?}", cdc_event);
        }
        let cdc_event = channel::recv_timeout(&mut rx2, Duration::from_millis(500))
            .unwrap()
            .unwrap();
        if let CdcEvent::Event(mut e) = cdc_event.0 {
            assert_eq!(e.region_id, 3);
            assert_eq!(e.request_id, 3);
            let event = e.event.take().unwrap();
            match event {
                Event_oneof_event::ResolvedTs(ts) => {
                    assert_eq!(ts, 3);
                }
                other => panic!("unknown event {:?}", other),
            }
        } else {
            panic!("unknown cdc event {:?}", cdc_event);
        }
    }

    #[test]
    fn test_deregister() {
        let mut suite = mock_endpoint(&CdcConfig::default(), None, ApiVersion::V1);
        suite.add_region(1, 100);
        let quota = Arc::new(MemoryQuota::new(usize::MAX));
        let (tx, mut rx) = channel::channel(ConnId::default(), 1, quota);
        let mut rx = rx.drain();

        let conn = Conn::new(ConnId::default(), tx, String::new());
        let conn_id = conn.get_id();
        suite.run(Task::OpenConn { conn });

        let mut req_header = Header::default();
        req_header.set_cluster_id(0);
        let mut req = ChangeDataRequest::default();
        req.set_region_id(1);
        let region_epoch = req.get_region_epoch().clone();
        let downstream = Downstream::new(
            "".to_string(),
            region_epoch.clone(),
            RequestId(0),
            conn_id,
            false,
            ObservedRange::default(),
        );
        let downstream_id = downstream.id;
        suite.run(Task::Register {
            request: req.clone(),
            downstream,
        });
        assert_eq!(suite.endpoint.capture_regions.len(), 1);

        let mut err_header = ErrorHeader::default();
        err_header.set_not_leader(Default::default());
        let deregister = Deregister::Downstream {
            conn_id,
            request_id: RequestId(0),
            region_id: 1,
            downstream_id,
            err: Some(Error::request(err_header.clone())),
        };
        suite.run(Task::Deregister(deregister));
        loop {
            let cdc_event = channel::recv_timeout(&mut rx, Duration::from_millis(500))
                .unwrap()
                .unwrap();
            if let CdcEvent::Event(mut e) = cdc_event.0 {
                let event = e.event.take().unwrap();
                match event {
                    Event_oneof_event::Error(err) => {
                        assert!(err.has_not_leader());
                        break;
                    }
                    other => panic!("unknown event {:?}", other),
                }
            }
        }
        assert_eq!(suite.endpoint.capture_regions.len(), 0);

        let downstream = Downstream::new(
            "".to_string(),
            region_epoch.clone(),
            RequestId(0),
            conn_id,
            false,
            ObservedRange::default(),
        );
        let new_downstream_id = downstream.id;
        suite.run(Task::Register {
            request: req.clone(),
            downstream,
        });
        assert_eq!(suite.endpoint.capture_regions.len(), 1);

        let deregister = Deregister::Downstream {
            conn_id,
            request_id: RequestId(0),
            region_id: 1,
            downstream_id,
            err: Some(Error::request(err_header.clone())),
        };
        suite.run(Task::Deregister(deregister));
        channel::recv_timeout(&mut rx, Duration::from_millis(200)).unwrap_err();
        assert_eq!(suite.endpoint.capture_regions.len(), 1);

        let deregister = Deregister::Downstream {
            conn_id,
            request_id: RequestId(0),
            region_id: 1,
            downstream_id: new_downstream_id,
            err: Some(Error::request(err_header.clone())),
        };
        suite.run(Task::Deregister(deregister));
        let cdc_event = channel::recv_timeout(&mut rx, Duration::from_millis(500))
            .unwrap()
            .unwrap();
        loop {
            if let CdcEvent::Event(mut e) = cdc_event.0 {
                let event = e.event.take().unwrap();
                match event {
                    Event_oneof_event::Error(err) => {
                        assert!(err.has_not_leader());
                        break;
                    }
                    other => panic!("unknown event {:?}", other),
                }
            }
        }
        assert_eq!(suite.endpoint.capture_regions.len(), 0);

        // Stale deregister should be filtered.
        let downstream = Downstream::new(
            "".to_string(),
            region_epoch,
            RequestId(0),
            conn_id,
            false,
            ObservedRange::default(),
        );
        suite.run(Task::Register {
            request: req,
            downstream,
        });
        assert_eq!(suite.endpoint.capture_regions.len(), 1);
        let deregister = Deregister::Delegate {
            region_id: 1,
            // A stale ObserveId (different from the actual one).
            observe_id: ObserveId::new(),
            err: Error::request(err_header),
        };
        suite.run(Task::Deregister(deregister));
        match channel::recv_timeout(&mut rx, Duration::from_millis(500)) {
            Err(_) => (),
            Ok(other) => panic!("unknown event {:?}", other),
        }
        assert_eq!(suite.endpoint.capture_regions.len(), 1);
    }

    #[test]
    fn test_broadcast_resolved_ts() {
        let cfg = CdcConfig {
            min_ts_interval: ReadableDuration(Duration::from_secs(60)),
            ..Default::default()
        };
        let mut suite = mock_endpoint(&cfg, None, ApiVersion::V1);

        // Open two connections a and b, registers region 1, 2 to conn a and
        // region 3 to conn b.
        let mut conn_rxs = vec![];
        let quota = Arc::new(MemoryQuota::new(usize::MAX));
        for region_ids in [vec![1, 2], vec![3]] {
            let (tx, rx) = channel::channel(ConnId::default(), 1, quota.clone());
            conn_rxs.push(rx);
            let conn = Conn::new(ConnId::default(), tx, String::new());
            let conn_id = conn.get_id();
            suite.run(Task::OpenConn { conn });

            for region_id in region_ids {
                suite.add_region(region_id, 100);
                let mut req_header = Header::default();
                req_header.set_cluster_id(0);
                let mut req = ChangeDataRequest::default();
                req.set_region_id(region_id);
                let region_epoch = req.get_region_epoch().clone();
                let downstream = Downstream::new(
                    "".to_string(),
                    region_epoch.clone(),
                    RequestId(0),
                    conn_id,
                    false,
                    ObservedRange::default(),
                );
                downstream.get_state().store(DownstreamState::Normal);
                suite.run(Task::Register {
                    request: req.clone(),
                    downstream,
                });
                let observe_id = suite.endpoint.capture_regions[&region_id].handle.id;
                let mut region = Region::default();
                region.set_id(region_id);
                suite
                    .capture_regions
                    .get_mut(&region_id)
                    .unwrap()
                    .init_lock_tracker();
                suite.finish_scan_locks(observe_id, region, Default::default());
            }
        }

        let assert_batch_resolved_ts = |drain: &mut channel::Drain,
                                        regions: Vec<u64>,
                                        resolved_ts: u64| {
            let cdc_event = channel::recv_timeout(&mut drain.drain(), Duration::from_millis(500))
                .unwrap()
                .unwrap();
            if let CdcEvent::ResolvedTs(r) = cdc_event.0 {
                assert_eq!(r.regions, regions);
                assert_eq!(r.ts, resolved_ts);
            } else {
                panic!("unknown cdc event {:?}", cdc_event);
            }
        };

        suite.run(Task::MinTs {
            regions: vec![1],
            min_ts: TimeStamp::from(1),
            current_ts: TimeStamp::zero(),
            #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
            trace_task_sequence: NOT_APPLICABLE,
        });
        // conn a must receive a resolved ts that only contains region 1.
        assert_batch_resolved_ts(conn_rxs.get_mut(0).unwrap(), vec![1], 1);
        // conn b must not receive any messages.
        channel::recv_timeout(
            &mut conn_rxs.get_mut(0).unwrap().drain(),
            Duration::from_millis(100),
        )
        .unwrap_err();

        suite.run(Task::MinTs {
            regions: vec![1, 2],
            min_ts: TimeStamp::from(2),
            current_ts: TimeStamp::zero(),
            #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
            trace_task_sequence: NOT_APPLICABLE,
        });
        // conn a must receive a resolved ts that contains region 1 and region 2.
        assert_batch_resolved_ts(conn_rxs.get_mut(0).unwrap(), vec![1, 2], 2);
        // conn b must not receive any messages.
        channel::recv_timeout(
            &mut conn_rxs.get_mut(1).unwrap().drain(),
            Duration::from_millis(100),
        )
        .unwrap_err();

        suite.run(Task::MinTs {
            regions: vec![1, 2, 3],
            min_ts: TimeStamp::from(3),
            current_ts: TimeStamp::zero(),
            #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
            trace_task_sequence: NOT_APPLICABLE,
        });
        // conn a must receive a resolved ts that contains region 1 and region 2.
        assert_batch_resolved_ts(conn_rxs.get_mut(0).unwrap(), vec![1, 2], 3);
        // conn b must receive a resolved ts that contains region 3.
        assert_batch_resolved_ts(conn_rxs.get_mut(1).unwrap(), vec![3], 3);

        suite.run(Task::MinTs {
            regions: vec![1, 3],
            min_ts: TimeStamp::from(4),
            current_ts: TimeStamp::zero(),
            #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
            trace_task_sequence: NOT_APPLICABLE,
        });
        // conn a must receive a resolved ts that only contains region 1.
        assert_batch_resolved_ts(conn_rxs.get_mut(0).unwrap(), vec![1], 4);
        // conn b must receive a resolved ts that contains region 3.
        assert_batch_resolved_ts(conn_rxs.get_mut(1).unwrap(), vec![3], 4);
    }

    // Suppose there are two Conn that capture the same region,
    // Region epoch = 2, Conn A with epoch = 2, Conn B with epoch = 1,
    // Conn A builds resolver successfully, but is disconnected before
    // scheduling resolver ready. Downstream in Conn A is unsubscribed.
    // When resolver ready is installed, downstream in Conn B is unsubscribed
    // too, because epoch not match.
    #[test]
    fn test_deregister_conn_then_delegate() {
        let mut suite = mock_endpoint(&CdcConfig::default(), None, ApiVersion::V1);
        suite.add_region(1, 100);
        let quota = Arc::new(MemoryQuota::new(usize::MAX));

        // Open conn a
        let (tx1, _rx1) = channel::channel(ConnId::default(), 1, quota.clone());
        let conn_a = Conn::new(ConnId::default(), tx1, String::new());
        let conn_id_a = conn_a.get_id();
        suite.run(Task::OpenConn { conn: conn_a });

        // Open conn b
        let (tx2, mut rx2) = channel::channel(ConnId::default(), 1, quota);
        let mut rx2 = rx2.drain();
        let conn_b = Conn::new(ConnId::default(), tx2, String::new());
        let conn_id_b = conn_b.get_id();
        suite.run(Task::OpenConn { conn: conn_b });

        // Register region 1 (epoch 2) at conn a.
        let mut req_header = Header::default();
        req_header.set_cluster_id(0);
        let mut req = ChangeDataRequest::default();
        req.set_region_id(1);
        req.mut_region_epoch().set_version(2);
        let region_epoch_2 = req.get_region_epoch().clone();
        let downstream = Downstream::new(
            "".to_string(),
            region_epoch_2.clone(),
            RequestId(0),
            conn_id_a,
            false,
            ObservedRange::default(),
        );
        suite.run(Task::Register {
            request: req.clone(),
            downstream,
        });
        assert_eq!(suite.endpoint.capture_regions.len(), 1);
        let observe_id = suite.endpoint.capture_regions[&1].handle.id;

        // Register region 1 (epoch 1) at conn b.
        let mut req_header = Header::default();
        req_header.set_cluster_id(0);
        let mut req = ChangeDataRequest::default();
        req.set_region_id(1);
        req.mut_region_epoch().set_version(1);
        let region_epoch_1 = req.get_region_epoch().clone();
        let downstream = Downstream::new(
            "".to_string(),
            region_epoch_1,
            RequestId(0),
            conn_id_b,
            false,
            ObservedRange::default(),
        );
        suite.run(Task::Register {
            request: req.clone(),
            downstream,
        });
        assert_eq!(suite.endpoint.capture_regions.len(), 1);

        // Deregister conn a.
        suite.run(Task::Deregister(Deregister::Conn(conn_id_a)));
        assert_eq!(suite.endpoint.capture_regions.len(), 1);

        // Schedule resolver ready (resolver is built by conn a).
        let mut region = Region::default();
        region.id = 1;
        region.set_region_epoch(region_epoch_2);
        suite
            .capture_regions
            .get_mut(&1)
            .unwrap()
            .init_lock_tracker();
        suite.run(Task::FinishScanLocks {
            observe_id,
            region: region.clone(),
            locks: Default::default(),
        });

        // Deregister deletgate due to epoch not match for conn b.
        let mut epoch_not_match = ErrorHeader::default();
        epoch_not_match
            .mut_epoch_not_match()
            .mut_current_regions()
            .push(region);
        suite.run(Task::Deregister(Deregister::Delegate {
            region_id: 1,
            observe_id,
            err: Error::request(epoch_not_match),
        }));
        assert_eq!(suite.endpoint.capture_regions.len(), 0);

        let event = recv_timeout(&mut rx2, Duration::from_millis(100))
            .unwrap()
            .unwrap()
            .0;
        assert!(
            event.event().get_error().has_epoch_not_match(),
            "{:?}",
            event
        );
    }

    #[test]
    fn test_resolved_region_heap() {
        let mut heap = ResolvedRegionHeap {
            heap: BinaryHeap::new(),
        };
        heap.push(5, 5.into());
        heap.push(4, 4.into());
        heap.push(6, 6.into());
        heap.push(3, 3.into());

        let (ts, regions) = heap.pop(0);
        assert_eq!(ts, TimeStamp::max());
        assert!(regions.is_empty());

        let (ts, regions) = heap.pop(2);
        assert_eq!(ts, 3.into());
        assert_eq!(regions.len(), 2);
        assert!(regions.contains(&3));
        assert!(regions.contains(&4));

        // Pop outliers more then it has.
        let (ts, regions) = heap.pop(3);
        assert_eq!(ts, 5.into());
        assert_eq!(regions.len(), 2);
        assert!(regions.contains(&5));
        assert!(regions.contains(&6));

        let mut heap1 = ResolvedRegionHeap {
            heap: BinaryHeap::new(),
        };
        heap1.push(5, 5.into());
        heap1.push(4, 4.into());
        heap1.push(6, 6.into());
        heap1.push(3, 3.into());

        let (ts, regions) = heap1.pop(1);
        assert_eq!(ts, 3.into());
        assert_eq!(regions.len(), 1);
        assert!(regions.contains(&3));
    }

    #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
    #[test]
    fn test_cdc_trace_interleaved_committed_and_resolved_sink_order() {
        let _guard = CDC_TRACE_TEST_SERIAL.lock().unwrap();
        set_cdc_trace_recorder(16);
        let conn_id = ConnId::new();
        let request_id = RequestId(60_080);
        let committed_region_id = 60_081;
        let resolved_region_id = 60_082;
        let (sink, mut drain) =
            channel::channel(conn_id, 1, Arc::new(MemoryQuota::new(usize::MAX)));
        let mut downstream = Downstream::new(
            String::new(),
            RegionEpoch::default(),
            request_id,
            conn_id,
            false,
            ObservedRange::default(),
        );
        downstream.set_sink(sink.clone());
        let conn = Conn::new(conn_id, sink, String::new());
        let mut connections = HashMap::default();
        connections.insert(conn_id, conn);

        let committed = Event {
            region_id: committed_region_id,
            event: Some(Event_oneof_event::Entries(EventEntries {
                entries: vec![
                    EventRow {
                        commit_ts: 17,
                        ..Default::default()
                    },
                    EventRow {
                        commit_ts: 11,
                        ..Default::default()
                    },
                ]
                .into(),
                ..Default::default()
            })),
            ..Default::default()
        };
        let mut expected_committed = committed.clone();
        expected_committed.set_request_id(request_id.0);
        let expected_committed_bytes = expected_committed.write_to_bytes().unwrap();
        downstream.sink_event(committed, false).unwrap();

        let mut advance = Advance::default();
        advance
            .multiplexing
            .entry((conn_id, request_id))
            .or_default()
            .push(resolved_region_id, TimeStamp::from(23));
        advance.emit_resolved_ts(&connections);

        let mut received = drain.drain();
        let committed_wire = recv_timeout(&mut received, Duration::from_millis(100))
            .unwrap()
            .unwrap()
            .0;
        assert_eq!(
            committed_wire.event().write_to_bytes().unwrap(),
            expected_committed_bytes
        );
        let resolved_wire = recv_timeout(&mut received, Duration::from_millis(100))
            .unwrap()
            .unwrap()
            .0;
        let mut expected_resolved = ResolvedTs::default();
        expected_resolved.set_ts(23);
        expected_resolved.set_request_id(request_id.0);
        expected_resolved.mut_regions().push(resolved_region_id);
        assert_eq!(
            resolved_wire.resolved_ts().write_to_bytes().unwrap(),
            expected_resolved.write_to_bytes().unwrap()
        );

        let sink_events: Vec<_> = drain_sorted()
            .into_iter()
            .filter(|event| matches!(event.payload, CdcEventPayload::Sink { .. }))
            .collect();
        assert_eq!(sink_events.len(), 2);
        assert!(sink_events[0].sequence < sink_events[1].sequence);
        assert_eq!(
            sink_events[0].payload,
            CdcEventPayload::Sink {
                kind: SinkKind::Committed,
                conn_id: conn_id.into_inner() as u64,
                request_id: request_id.0,
                region_id: committed_region_id,
                entry_count: 2,
                min_ts: 11,
                max_ts: 17,
                result: SinkResult::Accepted,
            }
        );
        assert_eq!(
            sink_events[1].payload,
            CdcEventPayload::Sink {
                kind: SinkKind::Resolved,
                conn_id: conn_id.into_inner() as u64,
                request_id: request_id.0,
                region_id: resolved_region_id,
                entry_count: 1,
                min_ts: 23,
                max_ts: 23,
                result: SinkResult::Accepted,
            }
        );
        set_cdc_trace_recorder(0);
    }

    #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
    #[test]
    fn test_cdc_trace_finish_scan_locks_uses_current_delegate_identity() {
        let _guard = CDC_TRACE_TEST_SERIAL.lock().unwrap();
        set_cdc_trace_recorder(4096);
        let mut suite = mock_endpoint(&CdcConfig::default(), None, ApiVersion::V1);
        let region_id = 60_004;
        let mut delegate = Delegate::new(
            region_id,
            Arc::new(MemoryQuota::new(usize::MAX)),
            Default::default(),
        );
        let observe_id = delegate.handle.id;
        let cdc_id = trace_observe_id(observe_id);
        assert!(delegate.init_lock_tracker());
        suite.capture_regions.insert(region_id, delegate);
        let mut region = Region::default();
        region.set_id(region_id);
        let mut locks = BTreeMap::new();
        locks.insert(Key::from_raw(b"todo6-endpoint-scan"), MiniLock::from_ts(70));

        suite.run(Task::FinishScanLocks {
            observe_id,
            region,
            locks,
        });

        let events: Vec<_> = drain_sorted()
            .into_iter()
            .filter_map(|event| match event.payload {
                CdcEventPayload::DelegateLock {
                    action,
                    region_id: 60_004,
                    cdc_id: event_cdc_id,
                    downstream_id,
                    phase,
                    key,
                    start_ts,
                    lock_count_delta,
                    resulting_min_ts,
                } if event_cdc_id == cdc_id => Some((
                    action,
                    downstream_id,
                    phase,
                    key,
                    start_ts,
                    lock_count_delta,
                    resulting_min_ts,
                )),
                _ => None,
            })
            .collect();
        assert_eq!(
            events,
            [
                (
                    DelegateLockAction::ScanLoaded,
                    NOT_APPLICABLE,
                    LockTrackerPhase::Preparing,
                    KeyIdentity {
                        hash: 0,
                        prefix: [0; 8],
                        len: 0,
                    },
                    0,
                    1,
                    Some(70),
                ),
                (
                    DelegateLockAction::ReplayComplete,
                    NOT_APPLICABLE,
                    LockTrackerPhase::Prepared,
                    KeyIdentity {
                        hash: 0,
                        prefix: [0; 8],
                        len: 0,
                    },
                    0,
                    0,
                    Some(70),
                ),
            ]
        );
        set_cdc_trace_recorder(0);
    }

    #[test]
    fn test_on_min_ts() {
        let cfg = CdcConfig {
            // Disable automatic advance resolved ts during test.
            min_ts_interval: ReadableDuration(Duration::from_secs(1000)),
            ..Default::default()
        };
        let mut suite = mock_endpoint(&cfg, None, ApiVersion::V1);
        let quota = Arc::new(MemoryQuota::new(usize::MAX));
        let (tx, mut rx) = channel::channel(ConnId::default(), 1, quota);
        let mut rx = rx.drain();

        let conn = Conn::new(ConnId::default(), tx, String::new());
        let conn_id = conn.get_id();
        suite.run(Task::OpenConn { conn });

        let mut req_header = Header::default();
        req_header.set_cluster_id(0);

        let mut regions = vec![];
        for id in 1..4097 {
            regions.push(id);
            suite.add_region(id, 100);

            let mut req = ChangeDataRequest::default();
            req.set_region_id(id);
            let region_epoch = req.get_region_epoch().clone();
            let downstream = Downstream::new(
                "".to_string(),
                region_epoch.clone(),
                RequestId(0),
                conn_id,
                false,
                ObservedRange::default(),
            );
            on_init_downstream(&downstream.get_state());
            post_init_downstream(&downstream.get_state());
            suite.run(Task::Register {
                request: req.clone(),
                downstream,
            });

            let mut locks = BTreeMap::<Key, MiniLock>::default();
            locks.insert(
                Key::from_encoded(vec![]),
                MiniLock::from_ts(TimeStamp::compose(0, id)),
            );
            let mut region = Region::default();
            region.id = id;
            region.set_region_epoch(region_epoch);
            suite
                .capture_regions
                .get_mut(&id)
                .unwrap()
                .init_lock_tracker();
            let failed = suite
                .capture_regions
                .get_mut(&id)
                .unwrap()
                .finish_scan_locks(region, locks)
                .unwrap();
            assert!(failed.is_empty());
        }
        suite
            .task_rx
            .recv_timeout(Duration::from_millis(100))
            .unwrap_err();

        suite.run(Task::MinTs {
            regions,
            min_ts: TimeStamp::compose(0, 4096),
            current_ts: TimeStamp::compose(0, 4096),
            #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
            trace_task_sequence: NOT_APPLICABLE,
        });

        // There should be at least 3 resolved ts events.
        let mut last_resolved_ts = 0;
        let mut last_batch_count = 0;
        for _ in 0..3 {
            let event = recv_timeout(&mut rx, Duration::from_millis(100))
                .unwrap()
                .unwrap()
                .0;
            assert!(last_resolved_ts < event.resolved_ts().ts, "{:?}", event);
            assert!(
                last_batch_count < event.resolved_ts().regions.len(),
                "{:?}",
                event
            );
            last_resolved_ts = event.resolved_ts().ts;
            last_batch_count = event.resolved_ts().regions.len();
        }
    }

    #[test]
    fn test_register_deregister_with_multiplexing() {
        let cfg = CdcConfig {
            min_ts_interval: ReadableDuration(Duration::from_secs(60)),
            ..Default::default()
        };
        let mut suite = mock_endpoint(&cfg, None, ApiVersion::V1);
        suite.add_region(1, 100);
        let quota = Arc::new(MemoryQuota::new(usize::MAX));
        let (tx, mut rx) = channel::channel(ConnId::default(), 1, quota);
        let mut rx = rx.drain();

        let conn = Conn::new(ConnId::default(), tx, String::new());
        let conn_id = conn.get_id();
        suite.run(Task::OpenConn { conn });

        let mut req_header = Header::default();
        req_header.set_cluster_id(0);
        let mut req = ChangeDataRequest::default();

        req.set_region_id(1);
        req.set_request_id(1);
        let region_epoch = req.get_region_epoch().clone();
        let downstream = Downstream::new(
            "".to_string(),
            region_epoch.clone(),
            RequestId(1),
            conn_id,
            false,
            ObservedRange::default(),
        );
        suite.run(Task::Register {
            request: req.clone(),
            downstream,
        });
        assert_eq!(suite.connections[&conn_id].downstreams_count(), 1);

        // Subscribe one region with a different request_id is allowed.
        req.set_request_id(2);
        let downstream = Downstream::new(
            "".to_string(),
            region_epoch.clone(),
            RequestId(2),
            conn_id,
            false,
            ObservedRange::default(),
        );
        suite.run(Task::Register {
            request: req.clone(),
            downstream,
        });
        assert_eq!(suite.connections[&conn_id].downstreams_count(), 2);

        // Subscribe one region with a same request_id is not allowed.
        req.set_request_id(2);
        let downstream = Downstream::new(
            "".to_string(),
            region_epoch.clone(),
            RequestId(2),
            conn_id,
            false,
            ObservedRange::default(),
        );
        suite.run(Task::Register {
            request: req.clone(),
            downstream,
        });
        assert_eq!(suite.connections[&conn_id].downstreams_count(), 2);
        let cdc_event = channel::recv_timeout(&mut rx, Duration::from_millis(500))
            .unwrap()
            .unwrap();
        let check = matches!(cdc_event.0, CdcEvent::Event(e) if {
            matches!(e.event, Some(Event_oneof_event::Error(ref err)) if {
                err.has_duplicate_request()
            })
        });
        assert!(check);

        // Deregister an unexist downstream.
        suite.run(Task::Deregister(Deregister::Downstream {
            conn_id,
            request_id: RequestId(1),
            region_id: 1,
            downstream_id: DownstreamId::new(),
            err: None,
        }));
        assert_eq!(suite.connections[&conn_id].downstreams_count(), 2);

        // Deregister an unexist delegate.
        suite.run(Task::Deregister(Deregister::Delegate {
            region_id: 1,
            observe_id: ObserveId::new(),
            err: Error::Rocks("test error".to_owned()),
        }));
        assert_eq!(suite.connections[&conn_id].downstreams_count(), 2);

        // Deregister an exist downstream.
        let downstream_id = suite.capture_regions[&1].downstreams()[0].id;
        suite.run(Task::Deregister(Deregister::Downstream {
            conn_id,
            request_id: RequestId(1),
            region_id: 1,
            downstream_id,
            err: Some(Error::Rocks("test error".to_owned())),
        }));
        assert_eq!(suite.connections[&conn_id].downstreams_count(), 1);
        let cdc_event = channel::recv_timeout(&mut rx, Duration::from_millis(500))
            .unwrap()
            .unwrap();
        let check = matches!(cdc_event.0, CdcEvent::Event(e) if {
            matches!(e.event, Some(Event_oneof_event::Error(ref err)) if {
                err.has_region_not_found()
            })
        });
        assert!(check);

        // Subscribe one region with a different request_id is allowed.
        req.set_request_id(1);
        let downstream = Downstream::new(
            "".to_string(),
            region_epoch.clone(),
            RequestId(1),
            conn_id,
            false,
            ObservedRange::default(),
        );
        suite.run(Task::Register {
            request: req.clone(),
            downstream,
        });
        assert_eq!(suite.connections[&conn_id].downstreams_count(), 2);

        // Deregister an exist delegate.
        let observe_id = suite.capture_regions[&1].handle.id;
        suite.run(Task::Deregister(Deregister::Delegate {
            region_id: 1,
            observe_id,
            err: Error::Rocks("test error".to_owned()),
        }));
        assert_eq!(suite.connections[&conn_id].downstreams_count(), 0);
        assert_eq!(suite.capture_regions.len(), 0);
        for _ in 0..2 {
            let cdc_event = channel::recv_timeout(&mut rx, Duration::from_millis(500))
                .unwrap()
                .unwrap();
            let check = matches!(cdc_event.0, CdcEvent::Event(e) if {
                matches!(e.event, Some(Event_oneof_event::Error(ref err)) if {
                    err.has_region_not_found()
                })
            });
            assert!(check);
        }

        // Resubscribe the region.
        for i in 1..=2 {
            req.set_request_id(i as _);
            let downstream = Downstream::new(
                "".to_string(),
                region_epoch.clone(),
                RequestId(i),
                conn_id,
                false,
                ObservedRange::default(),
            );
            suite.run(Task::Register {
                request: req.clone(),
                downstream,
            });
            assert_eq!(suite.connections[&conn_id].downstreams_count(), i as usize);
        }

        // Deregister the request.
        suite.run(Task::Deregister(Deregister::Request {
            conn_id,
            request_id: RequestId(1),
        }));
        assert_eq!(suite.connections[&conn_id].downstreams_count(), 1);
        suite.run(Task::Deregister(Deregister::Request {
            conn_id,
            request_id: RequestId(2),
        }));
        assert_eq!(suite.connections[&conn_id].downstreams_count(), 0);
        assert_eq!(suite.capture_regions.len(), 0);
        for _ in 0..2 {
            let cdc_event = channel::recv_timeout(&mut rx, Duration::from_millis(500))
                .unwrap()
                .unwrap();
            let check = matches!(cdc_event.0, CdcEvent::Event(e) if {
                matches!(e.event, Some(Event_oneof_event::Error(ref err)) if {
                    err.has_region_not_found()
                })
            });
            assert!(check);
        }

        // Resubscribe the region.
        suite.add_region(2, 100);
        for i in 1..=2 {
            req.set_request_id(1);
            req.set_region_id(i);
            let downstream = Downstream::new(
                "".to_string(),
                region_epoch.clone(),
                RequestId(1),
                conn_id,
                false,
                ObservedRange::default(),
            );
            suite.run(Task::Register {
                request: req.clone(),
                downstream,
            });
            assert_eq!(suite.connections[&conn_id].downstreams_count(), i as usize);
        }

        // Deregister regions one by one in the request.
        suite.run(Task::Deregister(Deregister::Region {
            conn_id,
            request_id: RequestId(1),
            region_id: 1,
        }));
        assert_eq!(suite.connections[&conn_id].downstreams_count(), 1);
        assert_eq!(suite.capture_regions.len(), 1);

        suite.run(Task::Deregister(Deregister::Region {
            conn_id,
            request_id: RequestId(1),
            region_id: 2,
        }));
        assert_eq!(suite.connections[&conn_id].downstreams_count(), 0);
        assert_eq!(suite.capture_regions.len(), 0);

        for _ in 0..2 {
            let cdc_event = channel::recv_timeout(&mut rx, Duration::from_millis(500))
                .unwrap()
                .unwrap();
            let check = matches!(cdc_event.0, CdcEvent::Event(e) if {
                matches!(e.event, Some(Event_oneof_event::Error(ref err)) if {
                    err.has_region_not_found()
                })
            });
            assert!(check);
        }
    }

    #[test]
    fn test_register_after_connection_deregistered() {
        let cfg = CdcConfig {
            min_ts_interval: ReadableDuration(Duration::from_secs(60)),
            ..Default::default()
        };
        let mut suite = mock_endpoint(&cfg, None, ApiVersion::V1);
        suite.add_region(1, 100);
        let quota = Arc::new(MemoryQuota::new(usize::MAX));
        let (tx, _rx) = channel::channel(ConnId::default(), 1, quota);

        let conn = Conn::new(ConnId::default(), tx, String::new());
        let conn_id = conn.get_id();
        suite.run(Task::OpenConn { conn });

        suite.run(Task::Deregister(Deregister::Conn(conn_id)));

        let mut req = ChangeDataRequest::default();

        req.set_region_id(1);
        req.set_request_id(1);
        let region_epoch = req.get_region_epoch().clone();
        let downstream = Downstream::new(
            "".to_string(),
            region_epoch.clone(),
            RequestId(1),
            conn_id,
            false,
            ObservedRange::default(),
        );
        suite.run(Task::Register {
            request: req,
            downstream,
        });
        assert!(suite.connections.is_empty());
    }

    #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
    fn cdc_trace_batch(observe_info: &CmdObserveInfo, region_id: u64) -> CmdBatch {
        let mut batch = CmdBatch::new(observe_info, region_id);
        batch.push(
            observe_info,
            region_id,
            Cmd::new(11, 12, Default::default(), Default::default()),
        );
        batch
    }

    #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
    fn cdc_trace_apply_batch(observe_info: &CmdObserveInfo, region_id: u64) -> CmdBatch {
        let make_cmd = |index, cf: &str, key: Key, value| {
            let mut put = PutRequest::default();
            put.set_cf(cf.to_owned());
            put.set_key(key.into_encoded());
            put.set_value(value);
            let mut request = Request::default();
            request.set_cmd_type(CmdType::Put);
            request.set_put(put);
            let mut raft_request = RaftCmdRequest::default();
            raft_request.mut_requests().push(request);
            Cmd::new(index, 20 + index, raft_request, Default::default())
        };
        let prewrite = Lock::new(
            LockType::Put,
            b"primary".to_vec(),
            5.into(),
            100,
            Some(b"value".to_vec()),
            TimeStamp::zero(),
            0,
            TimeStamp::zero(),
        );
        let commit = Write::new(WriteType::Put, 5.into(), Some(b"value".to_vec()));
        let rollback = Write::new(WriteType::Rollback, 7.into(), None);
        let mut batch = CmdBatch::new(observe_info, region_id);
        batch.push(
            observe_info,
            region_id,
            make_cmd(11, "lock", Key::from_raw(b"prewrite"), prewrite.to_bytes()),
        );
        batch.push(
            observe_info,
            region_id,
            make_cmd(
                12,
                "write",
                Key::from_raw(b"commit").append_ts(9.into()),
                commit.as_ref().to_bytes(),
            ),
        );
        batch.push(
            observe_info,
            region_id,
            make_cmd(
                13,
                "write",
                Key::from_raw(b"rollback").append_ts(7.into()),
                rollback.as_ref().to_bytes(),
            ),
        );
        batch
    }

    #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
    fn cdc_trace_stages(task_sequence: u64) -> Vec<(MultiBatchStage, MultiBatchErrorClass)> {
        drain_sorted()
            .into_iter()
            .filter_map(|event| match event.payload {
                CdcEventPayload::MultiBatch {
                    task_sequence: event_task_sequence,
                    stage,
                    error_class,
                    ..
                } if event_task_sequence == task_sequence => Some((stage, error_class)),
                _ => None,
            })
            .collect()
    }

    #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
    #[test]
    fn test_cdc_trace_multi_batch_successful_ordering() {
        let _guard = CDC_TRACE_TEST_SERIAL.lock().unwrap();
        set_cdc_trace_recorder(4096);
        let mut suite = mock_endpoint(&CdcConfig::default(), None, ApiVersion::V2);
        let mut delegate = Delegate::new(
            1,
            suite.sink_memory_quota.clone(),
            Arc::new(AtomicCell::new(TxnExtraOp::ReadOldValue)),
        );
        let observe_info = CmdObserveInfo::from_handle(
            delegate.handle.clone(),
            ObserveHandle::new(),
            ObserveHandle::new(),
        );
        let expected_cdc_id = trace_observe_id(delegate.handle.id);
        assert!(delegate.init_lock_tracker());
        let mut region = Region::default();
        region.set_id(1);
        delegate
            .finish_scan_locks(region, Default::default())
            .unwrap();
        suite.capture_regions.insert(1, delegate);
        let mut batches = vec![cdc_trace_apply_batch(&observe_info, 1)];

        <CdcObserver as raftstore::coprocessor::CmdObserver>::on_flush_applied_cmd_batch(
            &suite.observer,
            batches[0].level,
            &mut batches,
        );
        let task = suite
            .task_rx
            .recv_timeout(Duration::from_secs(1))
            .unwrap()
            .unwrap();
        suite.run(task);

        let events = drain_sorted();
        let attempt_sequence = events
            .iter()
            .find_map(|event| match event.payload {
                CdcEventPayload::MultiBatch {
                    stage: MultiBatchStage::EnqueueAttempt,
                    batch_cdc_id,
                    ..
                } if batch_cdc_id == expected_cdc_id => Some(event.sequence),
                _ => None,
            })
            .unwrap();
        let events: Vec<_> = events
            .into_iter()
            .filter(|event| match event.payload {
                CdcEventPayload::MultiBatch {
                    task_sequence,
                    stage: MultiBatchStage::EnqueueAttempt,
                    batch_cdc_id,
                    ..
                } => task_sequence == NOT_APPLICABLE && batch_cdc_id == expected_cdc_id,
                CdcEventPayload::MultiBatch { task_sequence, .. } => {
                    task_sequence == attempt_sequence
                }
                CdcEventPayload::ApplyCommand { cdc_id, .. } => cdc_id == expected_cdc_id,
                _ => false,
            })
            .collect();
        println!("typed CDC producer-to-terminal events: {events:?}");
        let stages: Vec<_> = events
            .iter()
            .filter_map(|event| match event.payload {
                CdcEventPayload::MultiBatch {
                    task_sequence,
                    stage: MultiBatchStage::EnqueueAttempt,
                    batch_cdc_id,
                    ..
                } if task_sequence == NOT_APPLICABLE && batch_cdc_id == expected_cdc_id => {
                    Some(MultiBatchStage::EnqueueAttempt)
                }
                CdcEventPayload::MultiBatch {
                    task_sequence,
                    stage,
                    ..
                } if task_sequence == attempt_sequence => Some(stage),
                _ => None,
            })
            .collect();
        assert_eq!(
            stages,
            [
                MultiBatchStage::EnqueueAttempt,
                MultiBatchStage::Enqueued,
                MultiBatchStage::Dequeued,
                MultiBatchStage::Applied,
            ]
        );
        let task_events: Vec<_> = events
            .iter()
            .filter_map(|event| match event.payload {
                CdcEventPayload::MultiBatch {
                    task_sequence,
                    stage,
                    batch_cdc_id,
                    current_cdc_id,
                    batch_count,
                    command_count,
                    first_index,
                    last_index,
                    ..
                } if (stage == MultiBatchStage::EnqueueAttempt
                    && batch_cdc_id == expected_cdc_id)
                    || task_sequence == attempt_sequence =>
                {
                    Some((
                        task_sequence,
                        stage,
                        batch_cdc_id,
                        current_cdc_id,
                        batch_count,
                        command_count,
                        first_index,
                        last_index,
                    ))
                }
                _ => None,
            })
            .collect();
        assert_eq!(task_events[0].0, NOT_APPLICABLE);
        assert!(
            task_events[1..]
                .iter()
                .all(|event| event.0 == attempt_sequence)
        );
        assert!(task_events.iter().all(|event| event.4 == 1));
        assert!(task_events.iter().all(|event| event.5 == 3));
        assert!(task_events.iter().all(|event| event.6 == 11));
        assert!(task_events.iter().all(|event| event.7 == 13));
        assert_eq!(task_events[3].2, task_events[3].3);
        assert_ne!(task_events[3].3, NOT_APPLICABLE);
        let apply_rows: Vec<_> = events
            .iter()
            .filter_map(|event| match event.payload {
                CdcEventPayload::ApplyCommand {
                    region_id,
                    cdc_id,
                    index,
                    term,
                    ordinal,
                    row_kind,
                    key,
                    start_ts,
                    commit_ts,
                } if cdc_id == expected_cdc_id => Some((
                    region_id, cdc_id, index, term, ordinal, row_kind, key, start_ts, commit_ts,
                )),
                _ => None,
            })
            .collect();
        assert_eq!(
            apply_rows,
            [
                (
                    1,
                    expected_cdc_id,
                    11,
                    31,
                    0,
                    ApplyRowKind::Prewrite,
                    KeyIdentity::from_encoded(Key::from_raw(b"prewrite").as_encoded()),
                    5,
                    None,
                ),
                (
                    1,
                    expected_cdc_id,
                    12,
                    32,
                    1,
                    ApplyRowKind::Commit,
                    KeyIdentity::from_encoded(Key::from_raw(b"commit").as_encoded()),
                    5,
                    Some(9),
                ),
                (
                    1,
                    expected_cdc_id,
                    13,
                    33,
                    2,
                    ApplyRowKind::Rollback,
                    KeyIdentity::from_encoded(Key::from_raw(b"rollback").as_encoded()),
                    7,
                    None,
                ),
            ]
        );
        set_cdc_trace_recorder(0);
    }

    #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
    #[test]
    fn test_cdc_trace_multi_batch_no_delegate() {
        let _guard = CDC_TRACE_TEST_SERIAL.lock().unwrap();
        set_cdc_trace_recorder(4096);
        let mut suite = mock_endpoint(&CdcConfig::default(), None, ApiVersion::V2);
        let observe_info = CmdObserveInfo::from_handle(
            ObserveHandle::new(),
            ObserveHandle::new(),
            ObserveHandle::new(),
        );
        suite.run(Task::MultiBatch {
            multi: vec![cdc_trace_batch(&observe_info, 7)],
            old_value_cb: Box::new(|_, _, _, _| Ok(None)),
            txn_file_loader: None,
            trace_task_sequence: 100,
        });
        assert_eq!(
            cdc_trace_stages(100),
            [
                (
                    MultiBatchStage::Dequeued,
                    MultiBatchErrorClass::NotApplicable,
                ),
                (
                    MultiBatchStage::DroppedNoDelegate,
                    MultiBatchErrorClass::NotApplicable,
                ),
            ]
        );
        set_cdc_trace_recorder(0);
    }

    #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
    #[test]
    fn test_cdc_trace_multi_batch_failed_delegate() {
        let _guard = CDC_TRACE_TEST_SERIAL.lock().unwrap();
        set_cdc_trace_recorder(4096);
        let mut suite = mock_endpoint(&CdcConfig::default(), None, ApiVersion::V2);
        let mut delegate = Delegate::new(1, suite.sink_memory_quota.clone(), Default::default());
        let observe_info = CmdObserveInfo::from_handle(
            delegate.handle.clone(),
            ObserveHandle::new(),
            ObserveHandle::new(),
        );
        delegate.mark_failed();
        suite.capture_regions.insert(1, delegate);
        suite.run(Task::MultiBatch {
            multi: vec![cdc_trace_batch(&observe_info, 1)],
            old_value_cb: Box::new(|_, _, _, _| Ok(None)),
            txn_file_loader: None,
            trace_task_sequence: 101,
        });
        assert_eq!(
            cdc_trace_stages(101),
            [
                (
                    MultiBatchStage::Dequeued,
                    MultiBatchErrorClass::NotApplicable,
                ),
                (
                    MultiBatchStage::SkippedDelegateFailed,
                    MultiBatchErrorClass::NotApplicable,
                ),
            ]
        );
        set_cdc_trace_recorder(0);
    }

    #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
    #[test]
    fn test_cdc_trace_multi_batch_stale_cdc_id() {
        let _guard = CDC_TRACE_TEST_SERIAL.lock().unwrap();
        set_cdc_trace_recorder(4096);
        let mut suite = mock_endpoint(&CdcConfig::default(), None, ApiVersion::V2);
        let delegate = Delegate::new(1, suite.sink_memory_quota.clone(), Default::default());
        suite.capture_regions.insert(1, delegate);
        let stale_observe_info = CmdObserveInfo::from_handle(
            ObserveHandle::new(),
            ObserveHandle::new(),
            ObserveHandle::new(),
        );
        suite.run(Task::MultiBatch {
            multi: vec![cdc_trace_batch(&stale_observe_info, 1)],
            old_value_cb: Box::new(|_, _, _, _| Ok(None)),
            txn_file_loader: None,
            trace_task_sequence: 102,
        });
        assert_eq!(
            cdc_trace_stages(102),
            [
                (
                    MultiBatchStage::Dequeued,
                    MultiBatchErrorClass::NotApplicable,
                ),
                (
                    MultiBatchStage::DiscardedStaleCdcId,
                    MultiBatchErrorClass::NotApplicable,
                ),
            ]
        );
        set_cdc_trace_recorder(0);
    }

    #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
    #[test]
    fn test_cdc_trace_multi_batch_delegate_error() {
        let _guard = CDC_TRACE_TEST_SERIAL.lock().unwrap();
        set_cdc_trace_recorder(4096);
        let mut suite = mock_endpoint(&CdcConfig::default(), None, ApiVersion::V2);
        let delegate = Delegate::new(1, suite.sink_memory_quota.clone(), Default::default());
        let observe_info = CmdObserveInfo::from_handle(
            delegate.handle.clone(),
            ObserveHandle::new(),
            ObserveHandle::new(),
        );
        suite.observer.subscribe_region(1, delegate.handle.id);
        suite.capture_regions.insert(1, delegate);
        let mut batch = cdc_trace_batch(&observe_info, 1);
        batch.cmds[0]
            .response
            .mut_header()
            .set_error(ErrorHeader::default());
        suite.run(Task::MultiBatch {
            multi: vec![batch],
            old_value_cb: Box::new(|_, _, _, _| Ok(None)),
            txn_file_loader: None,
            trace_task_sequence: 103,
        });
        assert_eq!(
            cdc_trace_stages(103),
            [
                (
                    MultiBatchStage::Dequeued,
                    MultiBatchErrorClass::NotApplicable,
                ),
                (
                    MultiBatchStage::DelegateError,
                    MultiBatchErrorClass::RequestError,
                ),
            ]
        );
        set_cdc_trace_recorder(0);
    }

    #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
    #[test]
    fn test_cdc_trace_delegate_error_classes() {
        assert_eq!(
            classify_delegate_error(
                &Error::request(ErrorHeader::default()),
                DelegateErrorOrigin::Request,
            ),
            MultiBatchErrorClass::RequestError,
        );
        assert_eq!(
            classify_delegate_error(
                &Error::Rocks("old-value read failed".to_owned()),
                DelegateErrorOrigin::SinkData,
            ),
            MultiBatchErrorClass::SinkData,
        );
        assert_eq!(
            classify_delegate_error(
                &Error::Rocks("txn-file load failed".to_owned()),
                DelegateErrorOrigin::SinkCdcExtra,
            ),
            MultiBatchErrorClass::SinkCdcExtra,
        );
        assert_eq!(
            classify_delegate_error(
                &Error::Sink(SendError::Disconnected),
                DelegateErrorOrigin::Request,
            ),
            MultiBatchErrorClass::Other,
        );
    }

    #[cfg(all(debug_assertions, feature = "debug-trace-cdc", feature = "failpoints"))]
    #[test]
    fn test_cdc_trace_multi_batch_pre_handle_failpoint_has_no_dequeue() {
        let _guard = CDC_TRACE_TEST_SERIAL.lock().unwrap();
        set_cdc_trace_recorder(4096);
        let mut suite = mock_endpoint(&CdcConfig::default(), None, ApiVersion::V2);
        let observe_info = CmdObserveInfo::from_handle(
            ObserveHandle::new(),
            ObserveHandle::new(),
            ObserveHandle::new(),
        );
        fail::cfg("cdc_before_handle_multi_batch", "return").unwrap();

        suite.run(Task::MultiBatch {
            multi: vec![cdc_trace_batch(&observe_info, 1)],
            old_value_cb: Box::new(|_, _, _, _| Ok(None)),
            txn_file_loader: None,
            trace_task_sequence: 104,
        });

        fail::remove("cdc_before_handle_multi_batch");
        assert!(cdc_trace_stages(104).is_empty());
        set_cdc_trace_recorder(0);
    }
}
