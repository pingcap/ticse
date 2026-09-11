// Copyright 2026 PingCAP, Inc.

//! Bounded, debug-only CDC ordering trace.
//!
//! The recorder keeps compact, fixed-size, typed events in a process-global
//! bounded ring and emits them at most once, synchronously, from the panic
//! hook. It adds no steady-state logging, files, metrics, or background work,
//! and it never changes CDC behavior: call sites only observe existing state.
//! An enabled recorder reserves both its ring and its panic-dump snapshot at
//! installation, for at most `2 * capacity * 128B` of event storage (64MiB at
//! the default capacity), plus fixed metadata. The dump therefore allocates no
//! memory while handling a panic.
//!
//! Events carry no component-owned types: timestamps are raw `TimeStamp`
//! values and IDs (region, observe, downstream, connection, request) are raw
//! `u64`s, so this crate stays near the bottom of the dependency graph.

#![cfg(all(debug_assertions, feature = "debug-trace-cdc"))]

use std::{
    collections::hash_map::DefaultHasher,
    hash::{Hash, Hasher},
    io::Write,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};

use arc_swap::ArcSwapOption;
use crossbeam::queue::ArrayQueue;
use lazy_static::lazy_static;

/// Marker for fields that carry no value for the event's stage (for example
/// the delegate `cdc_id` of a not-yet-scheduled task). Stage applicability is
/// documented per field, so the marker is unambiguous; real timestamps and IDs
/// on the traced paths are always smaller than `u64::MAX`.
pub const NOT_APPLICABLE: u64 = u64::MAX;

/// Same-process correlation token for an encoded key. It is not a persisted
/// or cross-version identifier.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KeyIdentity {
    /// `DefaultHasher` over the encoded key bytes.
    pub hash: u64,
    /// First up-to-8 bytes of the encoded key, zero padded.
    pub prefix: [u8; 8],
    /// Full encoded key length.
    pub len: u32,
}

impl KeyIdentity {
    pub fn from_encoded(encoded: &[u8]) -> Self {
        let mut hasher = DefaultHasher::new();
        encoded.hash(&mut hasher);
        let mut prefix = [0u8; 8];
        let n = encoded.len().min(8);
        prefix[..n].copy_from_slice(&encoded[..n]);
        KeyIdentity {
            hash: hasher.finish(),
            prefix,
            len: encoded.len() as u32,
        }
    }
}

/// Transaction command kinds visible at the CSE scheduler ingress.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TxnCommandKind {
    Prewrite,
    Commit,
    Rollback,
    ResolveLockCommit,
    ResolveLockRollback,
    Other,
}

/// How a concurrency-manager in-memory lock changed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CmLockAction {
    /// `None -> Some`.
    Inserted,
    /// `Some -> Some` with changed metadata.
    Replaced,
    /// `Some -> None` inside `KeyHandleGuard::with_lock`.
    RemovedByClosure,
    /// `Some -> None` when the guard was dropped after the write finished.
    RemovedByGuardDrop,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CmLockType {
    Put,
    Delete,
    Lock,
    Pessimistic,
    Shared,
}

/// Row kinds decoded from an applied Raft write command.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ApplyRowKind {
    Prewrite,
    Commit,
    Rollback,
}

/// Lifecycle stages of a `Task::MultiBatch`, including every loss/skip branch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MultiBatchStage {
    EnqueueAttempt,
    Enqueued,
    EnqueueFailed,
    Dequeued,
    Applied,
    DroppedNoDelegate,
    SkippedDelegateFailed,
    DiscardedStaleCdcId,
    DelegateError,
}

/// Coarse source of a delegate batch failure.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MultiBatchErrorClass {
    /// The stage is not `DelegateError`.
    NotApplicable,
    /// The Raft response or admin request carried a request error.
    RequestError,
    /// Decoding applied rows or reading old values failed.
    SinkData,
    /// Loading or decoding a transaction file failed.
    SinkCdcExtra,
    /// A failure outside the preceding classes.
    Other,
}

/// How a delegate lock-tracker entry changed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DelegateLockAction {
    /// `PendingLock::Track` appended while Preparing.
    BufferedTrack,
    /// `PendingLock::Untrack` appended while Preparing.
    BufferedUntrack,
    /// Inserted into the effective (Prepared) lock map.
    EffectiveInsert,
    /// Removed from the effective (Prepared) lock map.
    EffectiveRemove,
    /// `finish_prepare_lock_tracker` replayed buffered operations.
    ReplayComplete,
    /// Locks loaded by the initial scan.
    ScanLoaded,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LockTrackerPhase {
    Pending,
    Preparing,
    Prepared,
}

/// Lifecycle stages of min-ts advancement.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MinTsStage {
    /// `GetMinTS` returned and the concurrency-manager clamp was applied.
    PdResult,
    Enqueued,
    EnqueueFailed,
    Dequeued,
    /// A downstream watermark advanced.
    Advanced,
    /// A downstream watermark could not advance; see `blocked_reason`.
    Blocked,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MinTsPdResult {
    NotApplicable,
    Success,
    Error,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MinTsTrackerState {
    NotApplicable,
    NotReady,
    Ready,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MinTsBlockedReason {
    /// Not blocked (`Advanced`, or stages where blocking does not apply).
    NotApplicable,
    /// The delegate lock tracker is not Prepared yet (scan not finished).
    ScanBlocked,
    /// The delegate is Prepared, but this downstream is not ready to advance.
    DownstreamNotReady,
    /// An effective delegate lock clamps the watermark.
    LockBlocked,
    /// The computed value does not exceed the current watermark.
    Unchanged,
    /// Leadership resolution returned no Region, so no task was enqueued.
    NoRegions,
    /// The endpoint worker queue had reached its pending-task limit.
    SchedulerFull,
    /// The endpoint worker had stopped accepting tasks.
    SchedulerStopped,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SinkKind {
    Committed,
    Resolved,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SinkResult {
    Accepted,
    /// The downstream had no sink, so no channel send was attempted.
    NoSink,
    Disconnected,
    Full,
    Congested,
}

/// One typed CDC ordering event. All fields are fixed size; absence of a
/// genuinely optional value is modeled with `Option`, while fields that do not
/// apply to the event's stage use [`NOT_APPLICABLE`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CdcEventPayload {
    /// Earliest CSE-visible record of a transaction command at the scheduler.
    TxnCommand {
        cid: u64,
        region_id: u64,
        kind: TxnCommandKind,
        /// The command's single unambiguous key when the variant exposes one.
        key: Option<KeyIdentity>,
        /// Earliest CSE-visible start timestamp (TiDB/PD allocate it
        /// externally; this process only observes it).
        start_ts: u64,
        /// Commit timestamp, when the command variant already carries one.
        commit_ts: Option<u64>,
    },
    /// An authoritative concurrency-manager in-memory lock change, exactly as
    /// sampled by `global_min_lock_ts`.
    CmLock {
        action: CmLockAction,
        key: KeyIdentity,
        prior_start_ts: Option<u64>,
        new_start_ts: Option<u64>,
        lock_type: CmLockType,
        use_async_commit: bool,
        use_one_pc: bool,
        min_commit_ts: u64,
        for_update_ts: u64,
    },
    /// One CDC-relevant row decoded from an applied Raft write command.
    ApplyCommand {
        region_id: u64,
        /// Batch `cdc_id` observed at apply time.
        cdc_id: u64,
        index: u64,
        term: u64,
        /// Position of the command within its batch.
        ordinal: u32,
        row_kind: ApplyRowKind,
        key: KeyIdentity,
        start_ts: u64,
        commit_ts: Option<u64>,
    },
    /// A `Task::MultiBatch` stage. Task-level stages (`EnqueueAttempt`,
    /// `Enqueued`, `EnqueueFailed`, `Dequeued`) cover the whole task and set
    /// `region_id`/`current_cdc_id` to [`NOT_APPLICABLE`]; per-batch result
    /// stages describe one batch with `batch_count == 1`.
    MultiBatch {
        /// Correlates producer, dequeue, and terminal records of one task.
        task_sequence: u64,
        stage: MultiBatchStage,
        /// Failure source for `DelegateError`; otherwise `NotApplicable`.
        error_class: MultiBatchErrorClass,
        region_id: u64,
        batch_cdc_id: u64,
        current_cdc_id: u64,
        batch_count: u32,
        command_count: u32,
        first_index: u64,
        last_index: u64,
    },
    /// A delegate lock-tracker or downstream lock-heap change.
    DelegateLock {
        action: DelegateLockAction,
        region_id: u64,
        /// Current delegate `cdc_id`.
        cdc_id: u64,
        /// The affected downstream heap, or [`NOT_APPLICABLE`] for
        /// delegate-wide tracker/map changes.
        downstream_id: u64,
        phase: LockTrackerPhase,
        /// A zeroed identity (`len == 0`) marks whole-map actions
        /// (`ReplayComplete`, `ScanLoaded`), which real keys cannot have.
        key: KeyIdentity,
        start_ts: u64,
        /// Lock-count delta applied to the effective map or a downstream heap.
        lock_count_delta: i64,
        /// Resulting minimum lock timestamp after the change.
        resulting_min_ts: Option<u64>,
    },
    /// A min-ts advancement stage. Fields that do not apply to the stage are
    /// [`NOT_APPLICABLE`]: `PdResult` fills the PD/CM/clamp fields, `Enqueued`/
    /// `EnqueueFailed`/`Dequeued` carry only the task correlation, and
    /// `Advanced`/`Blocked` fill the per-downstream fields.
    MinTs {
        task_sequence: u64,
        stage: MinTsStage,
        pd_result: MinTsPdResult,
        tracker_state: MinTsTrackerState,
        blocked_reason: MinTsBlockedReason,
        region_id: u64,
        downstream_id: u64,
        /// Stable connection identity also used by downstream sink records.
        conn_id: u64,
        /// Stable request identity also used by downstream sink records.
        request_id: u64,
        /// `current_ts` returned by PD `GetMinTS`.
        pd_current_ts: u64,
        /// CM `global_min_lock_ts` sampled before clamping; `None` means the
        /// concurrency manager held no lock.
        cm_min_lock_ts: Option<u64>,
        /// Final clamped `min_ts` enqueued in `Task::MinTs`.
        final_min_ts: u64,
        /// The delegate's effective lock-heap minimum; `None` means the heap
        /// was empty.
        delegate_min_lock_ts: Option<u64>,
        /// The downstream watermark before this computation; `0` means it has
        /// never advanced (the code's own initial value).
        previous_advanced_to: u64,
        computed_advanced_to: u64,
        final_advanced_to: u64,
    },
    /// One committed/resolved chunk offered to a downstream sink. An absent
    /// sink is recorded before returning; attempted sends are recorded
    /// immediately after the synchronous send call. Never per row.
    Sink {
        kind: SinkKind,
        conn_id: u64,
        request_id: u64,
        region_id: u64,
        entry_count: u32,
        /// Committed: minimum commit timestamp of the chunk. Resolved: the
        /// resolved timestamp.
        min_ts: u64,
        /// Committed: maximum commit timestamp of the chunk. Resolved: same as
        /// `min_ts`.
        max_ts: u64,
        result: SinkResult,
    },
}

/// One recorded event: a globally unique sequence plus its payload.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CdcTraceEvent {
    pub sequence: u64,
    pub payload: CdcEventPayload,
}

// The ring is a fixed-size memory window; keep the record small enough that
// the default capacity stays cheap (262144 * 128B = 32MiB worst case).
const _: () = assert!(std::mem::size_of::<CdcTraceEvent>() <= 128);

/// Bounded, overwrite-on-full recorder. Recording needs no lock;
/// `ArrayQueue::force_push` provides the bounded window. A second event buffer
/// of the same capacity is reserved at installation for allocation-free panic
/// dumping, so event storage is bounded by `2 * capacity * 128B`.
pub struct CdcTraceRecorder {
    events: ArrayQueue<CdcTraceEvent>,
    dump_snapshot: Mutex<Vec<CdcTraceEvent>>,
    next_sequence: AtomicU64,
    overwritten: AtomicU64,
    dumped: AtomicBool,
}

impl CdcTraceRecorder {
    /// Creates a recorder retaining at most `capacity` events.
    ///
    /// # Panics
    /// Panics if `capacity` is zero; pass `0` to [`set_cdc_trace_recorder`]
    /// to disable/reset instead.
    pub fn new(capacity: usize) -> Self {
        assert!(capacity > 0, "CDC trace capacity must be nonzero");
        CdcTraceRecorder {
            events: ArrayQueue::new(capacity),
            dump_snapshot: Mutex::new(Vec::with_capacity(capacity)),
            next_sequence: AtomicU64::new(0),
            overwritten: AtomicU64::new(0),
            dumped: AtomicBool::new(false),
        }
    }

    /// Drains the ring and returns the retained events ordered by sequence.
    pub fn drain_sorted(&self) -> Vec<CdcTraceEvent> {
        let mut events: Vec<_> = std::iter::from_fn(|| self.events.pop()).collect();
        events.sort_by_key(|event| event.sequence);
        events
    }

    pub fn capacity(&self) -> usize {
        self.events.capacity()
    }

    pub fn overwritten(&self) -> u64 {
        self.overwritten.load(Ordering::Relaxed)
    }

    fn dump_preallocated(&self, writer: &mut dyn Write) -> std::io::Result<()> {
        let mut events = self
            .dump_snapshot
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        events.clear();
        while events.len() < events.capacity() {
            let Some(event) = self.events.pop() else {
                break;
            };
            events.push(event);
        }
        events.sort_unstable_by_key(|event| event.sequence);
        write_dump(writer, self, &events)
    }
}

lazy_static! {
    /// Process-global recorder. `None` means no queue is allocated and
    /// recording is a cheap no-op.
    static ref CDC_TRACE_RECORDER: ArcSwapOption<CdcTraceRecorder> = ArcSwapOption::from(None);
}

static CDC_TRACE_DUMP_RECORDER: Mutex<Option<Arc<CdcTraceRecorder>>> = Mutex::new(None);

/// Installs a fresh recorder, replacing any previous one. `capacity == 0`
/// disables recording and frees the queue.
pub fn set_cdc_trace_recorder(capacity: usize) {
    let recorder = if capacity == 0 {
        None
    } else {
        Some(Arc::new(CdcTraceRecorder::new(capacity)))
    };
    let mut dump_recorder = CDC_TRACE_DUMP_RECORDER
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    CDC_TRACE_RECORDER.store(recorder.clone());
    *dump_recorder = recorder;
}

/// Records one event. Returns the assigned sequence, or `None` when disabled.
pub fn record(payload: CdcEventPayload) -> Option<u64> {
    let guard = CDC_TRACE_RECORDER.load();
    let recorder = guard.as_ref()?;
    let sequence = recorder.next_sequence.fetch_add(1, Ordering::Relaxed);
    if recorder
        .events
        .force_push(CdcTraceEvent { sequence, payload })
        .is_some()
    {
        recorder.overwritten.fetch_add(1, Ordering::Relaxed);
    }
    Some(sequence)
}

/// Drains the global recorder, sequence ordered. For tests.
pub fn drain_sorted() -> Vec<CdcTraceEvent> {
    let guard = CDC_TRACE_RECORDER.load();
    guard
        .as_ref()
        .map(|recorder| recorder.drain_sorted())
        .unwrap_or_default()
}

/// Number of oldest events evicted by overwrite-on-full so far.
pub fn overwritten_count() -> u64 {
    let guard = CDC_TRACE_RECORDER.load();
    guard.as_ref().map(|r| r.overwritten()).unwrap_or(0)
}

/// Writes the bounded snapshot to `writer`, sequence ordered, with a stable
/// header. Empty or disabled recorders print nothing.
pub fn dump_to(writer: &mut dyn Write) -> std::io::Result<()> {
    let guard = CDC_TRACE_RECORDER.load();
    let Some(recorder) = guard.as_ref() else {
        return Ok(());
    };
    let events = recorder.drain_sorted();
    write_dump(writer, recorder, &events)
}

fn write_dump(
    writer: &mut dyn Write,
    recorder: &CdcTraceRecorder,
    events: &[CdcTraceEvent],
) -> std::io::Result<()> {
    let (Some(first), Some(last)) = (events.first(), events.last()) else {
        return Ok(());
    };
    writeln!(
        writer,
        "CDC ordering trace: capacity={} retained={} first_seq={} last_seq={} overwritten={}",
        recorder.capacity(),
        events.len(),
        first.sequence,
        last.sequence,
        recorder.overwritten(),
    )?;
    for event in events {
        writeln!(writer, "#{} {:?}", event.sequence, event.payload)?;
    }
    Ok(())
}

/// Dumps to stderr at most once per recorder. Subsequent calls are no-ops.
/// Used by the panic hook; never panics itself.
pub fn dump_to_stderr_once() {
    let recorder = {
        let recorder = CDC_TRACE_DUMP_RECORDER
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        recorder.as_ref().map(Arc::clone)
    };
    let Some(recorder) = recorder else {
        return;
    };
    if recorder.dumped.swap(true, Ordering::SeqCst) {
        return;
    }
    let stderr = std::io::stderr();
    let mut locked = stderr.lock();
    let _ = recorder.dump_preallocated(&mut locked);
    let _ = locked.flush();
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;

    /// Serializes tests that install/reset the process-global recorder.
    /// Poisoning is ignored so one panicking test cannot mask another's
    /// failure output.
    static TEST_SERIAL: Mutex<()> = Mutex::new(());

    fn install(capacity: usize) -> std::sync::MutexGuard<'static, ()> {
        let guard = TEST_SERIAL.lock().unwrap_or_else(|e| e.into_inner());
        set_cdc_trace_recorder(capacity);
        guard
    }

    fn sample_payload() -> CdcEventPayload {
        CdcEventPayload::MultiBatch {
            task_sequence: 0,
            stage: MultiBatchStage::Enqueued,
            error_class: MultiBatchErrorClass::NotApplicable,
            region_id: 1,
            batch_cdc_id: 2,
            current_cdc_id: NOT_APPLICABLE,
            batch_count: 1,
            command_count: 1,
            first_index: 10,
            last_index: 10,
        }
    }

    #[test]
    fn test_cdc_trace_disabled() {
        let _guard = TEST_SERIAL.lock().unwrap_or_else(|e| e.into_inner());
        set_cdc_trace_recorder(0);
        assert_eq!(record(sample_payload()), None);
        assert!(drain_sorted().is_empty());
        assert_eq!(overwritten_count(), 0);
        let mut buf = Vec::new();
        dump_to(&mut buf).unwrap();
        assert!(buf.is_empty());
    }

    #[test]
    fn test_cdc_trace_orders_concurrent_sequences() {
        let _guard = install(8192);
        let threads: Vec<_> = (0..4)
            .map(|_| {
                std::thread::spawn(|| {
                    for _ in 0..1000 {
                        record(sample_payload());
                    }
                })
            })
            .collect();
        for t in threads {
            t.join().unwrap();
        }
        let events = drain_sorted();
        assert_eq!(events.len(), 4000);
        // No overwrite happened, so the sorted sequences are exactly 0..4000.
        for (expected, event) in events.iter().enumerate() {
            assert_eq!(event.sequence, expected as u64);
        }
        assert_eq!(overwritten_count(), 0);
        set_cdc_trace_recorder(0);
    }

    #[test]
    fn test_cdc_trace_overwrites_oldest_and_counts_loss() {
        let _guard = install(8);
        for i in 0..20 {
            assert_eq!(record(sample_payload()), Some(i));
        }
        let events = drain_sorted();
        assert_eq!(events.len(), 8);
        assert_eq!(events.first().unwrap().sequence, 12);
        assert_eq!(events.last().unwrap().sequence, 19);
        assert_eq!(overwritten_count(), 12);
        set_cdc_trace_recorder(0);
    }

    #[test]
    fn test_cdc_trace_dump_is_one_shot() {
        let _guard = install(16);
        for _ in 0..4 {
            record(sample_payload());
        }
        let mut buf = Vec::new();
        dump_to(&mut buf).unwrap();
        let text = String::from_utf8(buf).unwrap();
        assert!(text.contains("CDC ordering trace"), "header: {text}");
        assert!(text.contains("capacity=16"), "header: {text}");
        assert!(text.contains("retained=4"), "header: {text}");
        assert!(text.contains("first_seq=0"), "header: {text}");
        assert!(text.contains("last_seq=3"), "header: {text}");
        assert!(text.contains("overwritten=0"), "header: {text}");
        assert_eq!(text.lines().count(), 1 + 4, "one line per event: {text}");
        // Drained: a second dump prints nothing.
        let mut buf = Vec::new();
        dump_to(&mut buf).unwrap();
        assert!(buf.is_empty());
        // The panic-hook path dumps at most once.
        record(sample_payload());
        dump_to_stderr_once();
        assert!(drain_sorted().is_empty());
        dump_to_stderr_once();
        set_cdc_trace_recorder(0);
    }

    #[test]
    fn test_cdc_trace_second_stderr_dump_returns() {
        let _guard = install(1);
        record(sample_payload());

        dump_to_stderr_once();
        dump_to_stderr_once();

        set_cdc_trace_recorder(0);
    }

    #[test]
    fn test_cdc_trace_preallocated_dump_matches_dump_to_after_overflow() {
        let _guard = install(4);
        for _ in 0..6 {
            record(sample_payload());
        }
        let mut expected = Vec::new();
        dump_to(&mut expected).unwrap();

        set_cdc_trace_recorder(4);
        for _ in 0..6 {
            record(sample_payload());
        }
        let recorder_guard = CDC_TRACE_RECORDER.load();
        let recorder = recorder_guard.as_ref().unwrap();
        let reserved_capacity = recorder
            .dump_snapshot
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .capacity();
        let mut actual = Vec::new();
        recorder.dump_preallocated(&mut actual).unwrap();

        assert_eq!(actual, expected);
        assert_eq!(
            recorder
                .dump_snapshot
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .capacity(),
            reserved_capacity
        );
        drop(recorder_guard);
        set_cdc_trace_recorder(0);
    }

    #[test]
    fn test_cdc_trace_event_is_bounded() {
        assert!(std::mem::size_of::<CdcTraceEvent>() <= 128);
        assert_eq!(std::mem::size_of::<CdcTraceEvent>(), 128);
        assert_eq!(std::mem::size_of::<KeyIdentity>(), 24);
        // No variant may own variable-sized data.
        assert_eq!(std::mem::size_of::<CdcEventPayload>(), 120);
    }

    #[test]
    fn test_cdc_trace_key_identity() {
        let a = KeyIdentity::from_encoded(b"hello-key");
        assert_eq!(a, KeyIdentity::from_encoded(b"hello-key"));
        assert_ne!(a, KeyIdentity::from_encoded(b"other-key"));
        assert_eq!(&a.prefix[..], b"hello-ke");
        assert_eq!(a.len, 9);
        let short = KeyIdentity::from_encoded(b"k");
        assert_eq!(short.prefix[0], b'k');
        assert_eq!(short.prefix[1..], [0; 7]);
    }
}
