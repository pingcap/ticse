// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Copyright 2026 PingCAP, Inc.

use std::sync::Mutex;

use api_version::ApiV2;
use kvengine::table::{InnerKey, SourceCursor};

use super::*;

const TARGET_RANKS: [usize; 4] = [2, 4, 6, 8];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WriteSource {
    BeforeRange,
    AtExcludedRangeStart,
    AtRangeStart,
    AtTarget,
    AtLastRangeKey,
    AtRangeEnd,
    PastRange,
    Eof,
}

impl WriteSource {
    fn ranks(self) -> &'static [usize] {
        match self {
            Self::BeforeRange => &[0],
            Self::AtExcludedRangeStart => &[1],
            Self::AtRangeStart => &[2, 3, 4, 5, 6, 7, 8],
            Self::AtTarget => &[4, 5, 6, 7, 8],
            Self::AtLastRangeKey => &[8],
            Self::AtRangeEnd => &[9],
            Self::PastRange => &[10],
            Self::Eof => &[0],
        }
    }

    fn positioned_rank(self) -> Option<usize> {
        match self {
            Self::BeforeRange => Some(0),
            Self::AtExcludedRangeStart => Some(1),
            Self::AtRangeStart => Some(2),
            Self::AtTarget => Some(4),
            Self::AtLastRangeKey => Some(8),
            Self::AtRangeEnd => Some(9),
            Self::PastRange => Some(10),
            Self::Eof => None,
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum LockSources {
    WritableOnly,
    ImmutableOnly,
    Split,
    ReverseSplit,
    Overlapping,
    WritablePastRange,
    ImmutablePastRange,
    WritableAtRangeEnd,
    ImmutableAtRangeEnd,
    WritableBeforeRange,
    ImmutableBeforeRange,
    BothBeforeRange,
    ImmutableAtLastKey,
    WritableAtLastKey,
    WritableAtExcludedStart,
    ImmutableAtExcludedStart,
}

impl LockSources {
    fn ranks(self) -> (&'static [usize], &'static [usize]) {
        match self {
            Self::WritableOnly => (&[], &TARGET_RANKS),
            Self::ImmutableOnly => (&TARGET_RANKS, &[]),
            Self::Split => (&[2, 6], &[4, 8]),
            Self::ReverseSplit => (&[4, 8], &[2, 6]),
            Self::Overlapping => (&TARGET_RANKS, &TARGET_RANKS),
            Self::WritablePastRange => (&TARGET_RANKS, &[10]),
            Self::ImmutablePastRange => (&[10], &TARGET_RANKS),
            Self::WritableAtRangeEnd => (&TARGET_RANKS, &[9]),
            Self::ImmutableAtRangeEnd => (&[9], &TARGET_RANKS),
            Self::WritableBeforeRange => (&TARGET_RANKS, &[0]),
            Self::ImmutableBeforeRange => (&[0], &TARGET_RANKS),
            Self::BothBeforeRange => (&[0, 2, 4, 6, 8], &[0, 2, 4, 6, 8]),
            Self::ImmutableAtLastKey => (&[8], &[2, 4, 6]),
            Self::WritableAtLastKey => (&[2, 4, 6], &[8]),
            Self::WritableAtExcludedStart => (&TARGET_RANKS, &[1]),
            Self::ImmutableAtExcludedStart => (&[1], &TARGET_RANKS),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ResolveAt {
    BeforeLocks,
    CurrentLock,
    PartialCache,
    AfterLocks,
    PositionedWrite,
    AdvancingWrite,
    WriteVisibleBeforeLockRemoval,
}

#[derive(Clone, Copy, Debug)]
enum ResolveKeys {
    Earlier,
    Current,
    Later,
    All,
}

impl ResolveKeys {
    fn ranks(self) -> &'static [usize] {
        match self {
            Self::Earlier => &[2],
            Self::Current => &[4],
            Self::Later => &[6, 8],
            Self::All => &TARGET_RANKS,
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct Case {
    desc: bool,
    positioned_before_scan: bool,
    target_type: LockType,
    immutable_write: WriteSource,
    writable_write: WriteSource,
    old_delete: bool,
    locks: LockSources,
    resolve_at: ResolveAt,
    resolve_keys: ResolveKeys,
}

impl Case {
    // Ranks always increase in scan order, including in reverse scans.
    fn key(self, engine: &TestEngine, rank: usize) -> Vec<u8> {
        engine
            .key_builder()
            .i_to_outer_key(900 + if self.desc { 10 - rank } else { rank })
    }

    fn lock_type(self, rank: usize) -> LockType {
        match rank {
            4 => self.target_type,
            6 => LockType::Delete,
            _ => LockType::Put,
        }
    }

    fn new_value(self, rank: usize) -> Vec<u8> {
        if self.lock_type(rank) == LockType::Delete {
            Vec::new()
        } else {
            format!("new-{rank}").into_bytes()
        }
    }

    fn source_batch(self, engine: &TestEngine, immutable: bool) -> WriteBatch {
        let mut wb = WriteBatch::default();
        wb.reset(1);
        let source = if immutable {
            self.immutable_write
        } else {
            self.writable_write
        };
        let version = if immutable { 5 } else { 7 };
        let old_value: &[u8] = if immutable {
            b"immutable-old"
        } else {
            b"writable-old"
        };
        for &rank in source.ranks() {
            // A true EOF source still has data, but entirely before the old
            // seek in scan order, so the explicit switch retains this generation.
            let key = if source == WriteSource::Eof {
                engine
                    .key_builder()
                    .i_to_outer_key(if self.desc { 1000 } else { 800 })
            } else {
                self.key(engine, rank)
            };
            let value = if rank == 4 && self.old_delete {
                b"".as_slice()
            } else {
                old_value
            };
            wb.put(
                WRITE_CF,
                &key,
                value,
                0,
                &UserMeta::new(version - 1, version).to_array(),
                version,
            );
        }
        let (old_locks, live_locks) = self.locks.ranks();
        // The committed primary is outside this shard's keyspace; every target
        // lock is a still-unresolved secondary of the same transaction.
        let mut committed_primary = ApiV2::get_txn_keyspace_prefix(2);
        committed_primary.extend_from_slice(b"primary");
        for &rank in if immutable { old_locks } else { live_locks } {
            let key = self.key(engine, rank);
            // The outside-range lock also exercises independent source positions.
            let start_ts = if TARGET_RANKS.contains(&rank) { 10 } else { 30 };
            let lock = Lock::new(
                self.lock_type(rank),
                if TARGET_RANKS.contains(&rank) {
                    committed_primary.clone()
                } else {
                    key.clone()
                },
                start_ts.into(),
                3000,
                (self.lock_type(rank) == LockType::Put).then(|| self.new_value(rank)),
                TimeStamp::zero(),
                1,
                TimeStamp::zero(),
            );
            wb.put(LOCK_CF, &key, &lock.to_bytes(), 0, &[], 0);
        }
        wb
    }

    fn resolve_batch(self, keys: &[Vec<u8>], write: bool, remove_lock: bool) -> WriteBatch {
        let mut wb = WriteBatch::default();
        wb.reset(1);
        for (&rank, key) in self.resolve_keys.ranks().iter().zip(keys) {
            if write {
                wb.put(
                    WRITE_CF,
                    key,
                    &self.new_value(rank),
                    0,
                    &UserMeta::new(10, 15).to_array(),
                    15,
                );
            }
            if remove_lock {
                wb.delete(LOCK_CF, key, 0);
            }
        }
        wb
    }

    fn expected(self, engine: &TestEngine) -> Vec<(Vec<u8>, Vec<u8>)> {
        (2..9)
            .filter_map(|rank| {
                let value = if TARGET_RANKS.contains(&rank) {
                    let value = self.new_value(rank);
                    if value.is_empty() {
                        return None;
                    }
                    value
                } else if self.writable_write.ranks().contains(&rank) {
                    b"writable-old".to_vec()
                } else if self.immutable_write.ranks().contains(&rank) {
                    b"immutable-old".to_vec()
                } else {
                    return None;
                };
                Some((self.key(engine, rank), value))
            })
            .collect()
    }
}

fn cursor(key: Option<Vec<u8>>, version: u64) -> Option<SourceCursor> {
    key.map(|key| SourceCursor {
        key: InnerKey::from_outer_key(&key).to_vec(),
        version,
    })
}

fn assert_sources(iter: &read::Iterator, mut expected: Vec<Option<SourceCursor>>, case: Case) {
    // MergeIterator swaps its children, so compare by key/version, not child order.
    let mut actual = iter.source_cursors_for_test();
    actual.sort();
    expected.sort();
    assert_eq!(actual, expected, "initial source cursors: {case:?}");
}

struct Trace {
    event: ScanTestEvent,
    after_mutation: bool,
    sources: Vec<Option<SourceCursor>>,
}

impl std::fmt::Debug for Trace {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let sources = self
            .sources
            .iter()
            .map(|cursor| {
                cursor
                    .as_ref()
                    .map(|cursor| (String::from_utf8_lossy(&cursor.key), cursor.version))
            })
            .collect::<Vec<_>>();
        f.debug_struct("Trace")
            .field("event", &self.event)
            .field("after_mutation", &self.after_mutation)
            .field("sources", &sources)
            .finish()
    }
}

fn run_case(engine: &TestEngine, applier_tx: &mpsc::Sender<ApplyTask>, case: Case) {
    engine.reset_memtables(1);

    // Keep one immutable generation and one writable generation in the captured
    // snapshot. Each CF's sources have independently chosen keys and versions.
    write_data(case.source_batch(engine, true), applier_tx);
    let immutable_lock_version = engine
        .get_shard(1)
        .unwrap()
        .new_snap_access()
        .get_mem_table_snap_version()
        .into_inner();
    switch_mem_table(applier_tx);
    write_data(case.source_batch(engine, false), applier_tx);
    let snap = engine.get_shard(1).unwrap().new_snap_access();
    let writable_lock_version = snap.get_mem_table_snap_version().into_inner();
    let lower = engine.key_builder().i_to_outer_key(902);
    let upper = engine.key_builder().i_to_outer_key(909);
    let mut scanner = CloudStoreScanner::new(
        snap,
        case.desc,
        false,
        TsSet::Empty,
        TsSet::from_u64s(vec![10]),
        20,
        Some(Key::from_raw(&lower)),
        Some(Key::from_raw(&upper)),
        false,
        false,
        false,
        runtime_config_with_fair_cpu_checkpoint_entries(0),
    )
    .unwrap();

    // Prepare historical iterator ranges without running another scanner range.
    // These source states do not assert how a completed prior scan would end.
    // A source before the new range is still valid in this old range; others
    // can remain positioned inside/beyond the new range despite outer invalidity.
    if case.positioned_before_scan {
        let (old_lower, old_upper) = if case.desc { (909, 911) } else { (900, 902) };
        let bounds = lock_range(engine, old_lower, old_upper);
        scanner.iter.set_range(bounds.0.clone(), bounds.1.clone());
        scanner
            .lock_scanner
            .read_through_iter
            .iter
            .set_range(bounds.0, bounds.1);
    }
    let before_range = [case.immutable_write, case.writable_write]
        .iter()
        .any(|source| {
            matches!(
                source,
                WriteSource::BeforeRange | WriteSource::AtExcludedRangeStart
            )
        });
    assert_eq!(
        scanner.iter.valid(),
        case.positioned_before_scan && before_range,
        "old range validity: {case:?}"
    );
    let write_cursors = vec![
        cursor(
            case.immutable_write
                .positioned_rank()
                .map(|rank| case.key(engine, rank)),
            5,
        ),
        cursor(
            case.writable_write
                .positioned_rank()
                .map(|rank| case.key(engine, rank)),
            7,
        ),
    ];
    assert_sources(
        &scanner.iter,
        if case.positioned_before_scan {
            write_cursors
        } else {
            vec![None, None]
        },
        case,
    );
    let (old_locks, live_locks) = case.locks.ranks();
    assert_sources(
        &scanner.lock_scanner.read_through_iter.iter,
        if case.positioned_before_scan {
            vec![
                cursor(
                    old_locks.first().map(|&rank| case.key(engine, rank)),
                    immutable_lock_version,
                ),
                cursor(
                    live_locks.first().map(|&rank| case.key(engine, rank)),
                    writable_lock_version,
                ),
            ]
        } else {
            vec![None, None]
        },
        case,
    );
    assert!(
        scanner
            .reset_range(
                case.desc,
                false,
                Some(Key::from_raw(&lower)),
                Some(Key::from_raw(&upper))
            )
            .unwrap()
    );
    TxnScanner::take_statistics(&mut scanner);

    // A callback blocks this exact read position while the real apply thread
    // completes the chosen write. No sleeps, global failpoints, or fake CFs.
    let current_key = case.key(engine, 4);
    let resolved_keys = case
        .resolve_keys
        .ranks()
        .iter()
        .map(|&rank| case.key(engine, rank))
        .collect::<Vec<_>>();
    let applied = Arc::new(AtomicUsize::new(0));
    let trace = Arc::new(Mutex::new(Vec::new()));
    let read_snap = scanner.snap.clone();
    let applier_tx = applier_tx.clone();
    let hook: ScanTestHook = {
        let applied = applied.clone();
        let trace = trace.clone();
        Arc::new(move |event, iter| {
            trace.lock().unwrap().push(Trace {
                event,
                after_mutation: false,
                sources: iter.source_cursors_for_test(),
            });
            let apply = |write, remove_lock| {
                let positions = iter.source_cursors_for_test();
                write_data(
                    case.resolve_batch(&resolved_keys, write, remove_lock),
                    &applier_tx,
                );
                // Fresh reads of the same SnapAccess observe the applied commit,
                // while these already-positioned sources must not move by themselves.
                for (&rank, key) in case.resolve_keys.ranks().iter().zip(&resolved_keys) {
                    let value = read_snap.get(WRITE_CF, key, 20);
                    assert_eq!(value.version, 15, "{case:?}");
                    assert_eq!(value.get_value(), case.new_value(rank), "{case:?}");
                    let lock = read_snap.get(
                        LOCK_CF,
                        key,
                        read_snap.get_mem_table_snap_version().into_inner(),
                    );
                    let retained_old_lock = case.locks.ranks().0.contains(&rank);
                    assert_eq!(
                        lock.value_len() > 0,
                        !remove_lock || retained_old_lock,
                        "lock visibility after apply: {case:?}"
                    );
                }
                let after = iter.source_cursors_for_test();
                assert_eq!(
                    after, positions,
                    "apply moved a positioned source: {case:?}"
                );
                trace.lock().unwrap().push(Trace {
                    event,
                    after_mutation: true,
                    sources: after,
                });
            };
            let at_current = iter.valid() && iter.key() == current_key;
            let matches = match case.resolve_at {
                ResolveAt::BeforeLocks => event == ScanTestEvent::BeforeLockRange,
                ResolveAt::CurrentLock => event == ScanTestEvent::BeforeLockKey && at_current,
                ResolveAt::PartialCache => event == ScanTestEvent::AfterLockCached && at_current,
                ResolveAt::AfterLocks => event == ScanTestEvent::AfterLockRange,
                ResolveAt::PositionedWrite => event == ScanTestEvent::AfterWriteRange,
                ResolveAt::AdvancingWrite => event == ScanTestEvent::BeforeWriteNext && at_current,
                ResolveAt::WriteVisibleBeforeLockRemoval => event == ScanTestEvent::BeforeLockRange,
            };
            if matches
                && applied
                    .compare_exchange(0, 1, Ordering::SeqCst, Ordering::SeqCst)
                    .is_ok()
            {
                let remove_lock = case.resolve_at != ResolveAt::WriteVisibleBeforeLockRemoval;
                apply(true, remove_lock);
            }
            if case.resolve_at == ResolveAt::WriteVisibleBeforeLockRemoval
                && event == ScanTestEvent::AfterWriteRange
                && applied
                    .compare_exchange(1, 2, Ordering::SeqCst, Ordering::SeqCst)
                    .is_ok()
            {
                apply(false, true);
            }
        })
    };
    scanner.test_hook = Some(hook.clone());
    scanner.lock_scanner.read_through_iter.test_hook = Some(hook);

    // Only this target range is checked. Expectations come from transaction
    // semantics at read ts 20, independent of the positioned iterator state.
    let mut actual = Vec::new();
    while let Some((key, value)) = scanner
        .next()
        .unwrap_or_else(|err| panic!("{case:?}: {err:?}; trace={:?}", trace.lock().unwrap()))
    {
        actual.push((key.into_raw().unwrap(), value));
    }
    let expected_writes = if case.resolve_at == ResolveAt::WriteVisibleBeforeLockRemoval {
        2
    } else {
        1
    };
    assert_eq!(
        applied.load(Ordering::SeqCst),
        expected_writes,
        "unreached mutation point: {case:?}; trace={:?}",
        trace.lock().unwrap()
    );
    assert_eq!(
        actual,
        case.expected(engine),
        "{case:?}; trace={:?}",
        trace.lock().unwrap()
    );
    let commits_before_write_position = !matches!(
        case.resolve_at,
        ResolveAt::PositionedWrite | ResolveAt::AdvancingWrite
    );
    let writable_has_old_rows = matches!(
        case.writable_write,
        WriteSource::AtRangeStart | WriteSource::AtTarget | WriteSource::AtLastRangeKey
    );
    // Forward cursors below the inclusive start must seek. Reverse cursors
    // exactly at the exclusive upper bound can instead advance past that key.
    let boundary_needs_seek = case.immutable_write == WriteSource::BeforeRange
        || case.writable_write == WriteSource::BeforeRange
        || (!case.desc && before_range);
    let expected_seeks = usize::from(
        !case.positioned_before_scan
            || commits_before_write_position
            || writable_has_old_rows
            || boundary_needs_seek,
    );
    assert_eq!(
        scanner.stats.write.seek, expected_seeks,
        "Write positioning: {case:?}"
    );
    assert!(
        scanner.next().unwrap().is_none(),
        "extra output: {:?}",
        case
    );
}

#[test]
fn test_cloud_store_single_range_with_positioned_sources_and_concurrent_resolves() {
    use WriteSource::*;
    let (engine, applier_tx) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
    // Keep the two generations in memory; fixture resets must not race flush.
    engine.set_shard_active(1, false);
    let sources = [
        BeforeRange,
        AtExcludedRangeStart,
        AtRangeStart,
        AtTarget,
        AtLastRangeKey,
        AtRangeEnd,
        PastRange,
        Eof,
    ];
    let lock_layouts = [
        LockSources::WritableOnly,
        LockSources::ImmutableOnly,
        LockSources::Split,
        LockSources::ReverseSplit,
        LockSources::Overlapping,
        LockSources::WritablePastRange,
        LockSources::ImmutablePastRange,
        LockSources::WritableAtRangeEnd,
        LockSources::ImmutableAtRangeEnd,
        LockSources::WritableBeforeRange,
        LockSources::ImmutableBeforeRange,
        LockSources::BothBeforeRange,
        LockSources::ImmutableAtLastKey,
        LockSources::WritableAtLastKey,
        LockSources::WritableAtExcludedStart,
        LockSources::ImmutableAtExcludedStart,
    ];
    let timings = [
        ResolveAt::BeforeLocks,
        ResolveAt::CurrentLock,
        ResolveAt::PartialCache,
        ResolveAt::AfterLocks,
        ResolveAt::PositionedWrite,
        ResolveAt::AdvancingWrite,
        ResolveAt::WriteVisibleBeforeLockRemoval,
    ];
    let resolve_key_sets = [
        ResolveKeys::Earlier,
        ResolveKeys::Current,
        ResolveKeys::Later,
        ResolveKeys::All,
    ];
    let concurrent_writes = [
        (AtTarget, AtTarget),
        (AtTarget, Eof),
        (Eof, AtTarget),
        (Eof, Eof),
        (AtTarget, PastRange),
    ];
    let concurrent_locks = [
        LockSources::WritableOnly,
        LockSources::ImmutableOnly,
        LockSources::Split,
        LockSources::ReverseSplit,
        LockSources::Overlapping,
    ];
    let mut cursor_cases = Vec::new();
    let mut concurrent_cases = Vec::new();
    let mut fresh_cases = Vec::new();
    let mut old_delete_cases = Vec::new();
    for desc in [false, true] {
        let base = Case {
            desc,
            positioned_before_scan: true,
            target_type: LockType::Put,
            immutable_write: AtTarget,
            writable_write: AtTarget,
            old_delete: false,
            locks: LockSources::Split,
            resolve_at: ResolveAt::PositionedWrite,
            resolve_keys: ResolveKeys::Current,
        };

        // Cover every pair of Write source positions and every Lock layout.
        // Keep the mutation fixed instead of multiplying boundary coverage by
        // every timing, key set, and operation type.
        for immutable_write in sources {
            for writable_write in sources {
                for locks in lock_layouts {
                    cursor_cases.push(Case {
                        immutable_write,
                        writable_write,
                        locks,
                        ..base
                    });
                }
            }
        }

        // Cross all mutation timings and affected keys with representative
        // sources: a held old version, EOF, and a live cursor beyond the range.
        for (immutable_write, writable_write) in concurrent_writes {
            for locks in concurrent_locks {
                for target_type in [LockType::Put, LockType::Delete] {
                    for resolve_at in timings {
                        for resolve_keys in resolve_key_sets {
                            concurrent_cases.push(Case {
                                immutable_write,
                                writable_write,
                                locks,
                                target_type,
                                resolve_at,
                                resolve_keys,
                                ..base
                            });
                        }
                    }
                }
            }
        }

        // Unpositioned sources have no historical cursor location to combine.
        // Retain data present/absent and mutable-only/split locks for all timings.
        for (immutable_write, writable_write) in [(AtRangeStart, AtRangeStart), (Eof, Eof)] {
            for locks in [LockSources::WritableOnly, LockSources::Split] {
                for target_type in [LockType::Put, LockType::Delete] {
                    for resolve_at in timings {
                        for resolve_keys in resolve_key_sets {
                            fresh_cases.push(Case {
                                positioned_before_scan: false,
                                immutable_write,
                                writable_write,
                                locks,
                                target_type,
                                resolve_at,
                                resolve_keys,
                                ..base
                            });
                        }
                    }
                }
            }
        }

        // A new Put must revive an old Delete; a new Delete must stay absent.
        // Exercise this while Write holds the old tombstone, without repeating
        // all cursor boundaries and lock layouts.
        for locks in [LockSources::WritableOnly, LockSources::Overlapping] {
            for target_type in [LockType::Put, LockType::Delete] {
                for resolve_at in [ResolveAt::PositionedWrite, ResolveAt::AdvancingWrite] {
                    for resolve_keys in [ResolveKeys::Current, ResolveKeys::All] {
                        old_delete_cases.push(Case {
                            old_delete: true,
                            locks,
                            target_type,
                            resolve_at,
                            resolve_keys,
                            ..base
                        });
                    }
                }
            }
        }
    }

    let mut completed = 0;
    for (group, cases) in [
        ("cursor positions", cursor_cases),
        ("concurrent resolves", concurrent_cases),
        ("fresh scan", fresh_cases),
        ("old delete", old_delete_cases),
    ] {
        let mut group_completed = 0;
        for case in cases {
            // This checkpoint requires an old write at target rank 4.
            if !case.immutable_write.ranks().contains(&4)
                && !case.writable_write.ranks().contains(&4)
                && case.resolve_at == ResolveAt::AdvancingWrite
            {
                continue;
            }
            run_case(&engine, &applier_tx, case);
            group_completed += 1;
        }
        println!("verified {group_completed} {group} cases");
        completed += group_completed;
    }
    println!("verified {completed} deterministic single-range cases");
}
