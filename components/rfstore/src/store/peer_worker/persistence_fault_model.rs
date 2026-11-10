// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Bounded Store-local crash model for the IO ordering contract. The actual
//! fair queue and WAL/reopen path are exercised separately. Here all eligible
//! fair heads may win, and an interrupted physical write may recover the old
//! prefix or the whole new batch. Reopen reconstructs only volatile state.
//! These are assumptions at this boundary, where filesystem operations and
//! recovery writes are represented by their resulting logical record sets.

use std::collections::{HashSet, VecDeque};

type Records = u16;
type Units = u8;

#[derive(Clone, Copy)]
struct Unit {
    // None is a global barrier. Keyspace 0 is an ordinary known attribution.
    owner: Option<(u8, u8)>,
    records: Records,
    estimated_bytes: usize,
}

const SPLIT: usize = 4;
const REPLACE_CHILD: usize = 5;
const CLEANUP_PARENT: usize = 6;
const WORK: [Unit; 7] = [
    Unit {
        owner: Some((1, 0)),
        records: 1 << 0,
        estimated_bytes: 0,
    },
    Unit {
        owner: Some((2, 41)),
        records: 1 << 1,
        estimated_bytes: 2,
    },
    Unit {
        owner: Some((1, 42)),
        records: 1 << 2,
        estimated_bytes: 3,
    },
    Unit {
        owner: Some((1, 0)),
        records: 1 << 3,
        estimated_bytes: 1,
    },
    Unit {
        owner: None,
        // Distinct parent and child records in one atomic envelope.
        records: (1 << 4) | (1 << 5),
        estimated_bytes: 7,
    },
    Unit {
        owner: None,
        records: 1 << 6,
        estimated_bytes: 0,
    },
    Unit {
        owner: None,
        records: 1 << 7,
        estimated_bytes: 1,
    },
];

fn unit_bit(index: usize) -> Units {
    1 << index
}

fn has_unit(records: Records, index: usize) -> bool {
    records & WORK[index].records == WORK[index].records
}

fn records_for(batch: &[usize]) -> Records {
    batch
        .iter()
        .fold(0, |records, &index| records | WORK[index].records)
}

#[derive(Clone, Copy, Debug)]
enum Mode {
    Fifo,
    Fair,
}

#[derive(Clone, Copy, Debug)]
enum BatchLimit {
    Units(usize),
    Bytes(usize),
}

fn batch_bytes(batch: &[usize]) -> usize {
    batch.iter().map(|&index| WORK[index].estimated_bytes).sum()
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
enum Phase {
    Idle,
    Selected(Vec<usize>),
    Writing(Vec<usize>),
    Notify(Vec<usize>),
    ReleaseParent(Vec<usize>),
    Stopped,
    Reopening,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct State {
    // Logical history of recovered records, rather than bytes remaining after
    // cleanup. Parent cleanup has its own durable tombstone effect.
    media: Records,
    // An external observer remembers IO-owned completion, even after a crash.
    notified: Units,
    pending: Units,
    barriers: Units,
    parent_edge: bool,
    phase: Phase,
}

impl State {
    fn initial() -> Self {
        Self {
            media: 0,
            notified: 0,
            pending: 0,
            barriers: 0,
            parent_edge: false,
            phase: Phase::Idle,
        }
    }

    fn enqueue_next(&self) -> Option<Self> {
        // Remaining logical work may be resubmitted in producer order. This
        // abstracts the caller's retry policy and does not model Raft retry.
        let index = (0..WORK.len())
            .find(|&index| self.pending & unit_bit(index) == 0 && !has_unit(self.media, index))?;
        if index == CLEANUP_PARENT && self.parent_edge {
            return None;
        }
        let mut next = self.clone();
        let migration = WORK[index].owner.is_some_and(|(peer, keyspace)| {
            (0..index)
                .rev()
                .filter(|&earlier| self.pending & unit_bit(earlier) != 0)
                .filter_map(|earlier| WORK[earlier].owner)
                .find(|&(pending_peer, _)| pending_peer == peer)
                .is_some_and(|(_, previous_keyspace)| previous_keyspace != keyspace)
        });
        next.pending |= unit_bit(index);
        if migration || WORK[index].owner.is_none() {
            next.barriers |= unit_bit(index);
        }
        if index == SPLIT {
            next.parent_edge = true;
        }
        Some(next)
    }

    fn heads(&self, mode: Mode) -> Vec<usize> {
        let mut heads = Vec::new();
        for (index, unit) in WORK.iter().enumerate() {
            if self.pending & unit_bit(index) == 0 {
                continue;
            }
            if matches!(mode, Mode::Fifo) {
                heads.push(index);
                break;
            }
            if self.barriers & unit_bit(index) != 0 {
                if heads.is_empty() {
                    heads.push(index);
                }
                break;
            }
            let keyspace = unit.owner.unwrap().1;
            if heads
                .iter()
                .all(|&head| WORK[head].owner.unwrap().1 != keyspace)
            {
                heads.push(index);
            }
        }
        heads
    }

    fn select_batches(
        &self,
        mode: Mode,
        limit: BatchLimit,
        batch: Vec<usize>,
        next: &mut Vec<Self>,
    ) {
        for index in self.heads(mode) {
            // Model a chosen head that cannot join the current batch. Its
            // pending state stays intact until a later selection round.
            if let BatchLimit::Bytes(max_bytes) = limit {
                if !batch.is_empty()
                    && batch_bytes(&batch) + WORK[index].estimated_bytes > max_bytes
                {
                    let mut full = self.clone();
                    full.phase = Phase::Selected(batch.clone());
                    next.push(full);
                    continue;
                }
            }
            let mut selected = self.clone();
            selected.pending &= !unit_bit(index);
            let mut batch = batch.clone();
            batch.push(index);
            let at_limit = match limit {
                BatchLimit::Units(max_units) => batch.len() == max_units,
                BatchLimit::Bytes(max_bytes) => batch_bytes(&batch) >= max_bytes,
            };
            if selected.pending == 0
                || at_limit
                || (matches!(mode, Mode::Fair) && selected.barriers & unit_bit(index) != 0)
            {
                selected.phase = Phase::Selected(batch);
                next.push(selected);
            } else {
                selected.select_batches(mode, limit, batch, next);
            }
        }
    }

    fn step(&self, mode: Mode, limit: BatchLimit) -> Vec<Self> {
        let mut next = self.clone();
        next.phase = match &self.phase {
            Phase::Idle => {
                let mut next: Vec<_> = self.enqueue_next().into_iter().collect();
                self.select_batches(mode, limit, Vec::new(), &mut next);
                return next;
            }
            Phase::Selected(batch) => Phase::Writing(batch.clone()),
            Phase::Writing(batch) => {
                next.media |= records_for(batch);
                for &index in batch {
                    next.barriers &= !unit_bit(index);
                }
                Phase::Notify(batch.clone())
            }
            Phase::Notify(batch) => {
                let (&index, remaining) = batch.split_first().unwrap();
                next.notified |= unit_bit(index);
                if index == REPLACE_CHILD {
                    Phase::ReleaseParent(remaining.to_vec())
                } else {
                    notify_or_idle(remaining)
                }
            }
            Phase::ReleaseParent(remaining) => {
                next.parent_edge = false;
                notify_or_idle(remaining)
            }
            Phase::Stopped => {
                // Reopen reconstructs the edge from the recovered child state.
                next.parent_edge =
                    has_unit(self.media, SPLIT) && !has_unit(self.media, REPLACE_CHILD);
                Phase::Reopening
            }
            Phase::Reopening => Phase::Idle,
        };
        vec![next]
    }

    fn crash(&self, retain_in_flight: bool) -> Self {
        let mut stopped = Self::initial();
        stopped.media = self.media;
        stopped.notified = self.notified;
        stopped.phase = Phase::Stopped;
        if retain_in_flight {
            let Phase::Writing(batch) = &self.phase else {
                unreachable!();
            };
            stopped.media |= records_for(batch);
        }
        stopped
    }
}

fn notify_or_idle(remaining: &[usize]) -> Phase {
    if remaining.is_empty() {
        Phase::Idle
    } else {
        Phase::Notify(remaining.to_vec())
    }
}

fn needs_predecessor(mode: Mode, earlier: usize, later: usize) -> bool {
    if matches!(mode, Mode::Fifo) {
        return true;
    }
    match (WORK[earlier].owner, WORK[later].owner) {
        (Some((peer, keyspace)), Some((other_peer, other_keyspace))) => {
            peer == other_peer || keyspace == other_keyspace
        }
        _ => true,
    }
}

fn check(state: &State, mode: Mode) -> Result<(), &'static str> {
    let check_order = |records, index| {
        (0..index)
            .all(|earlier| !needs_predecessor(mode, earlier, index) || has_unit(records, earlier))
    };
    for (index, unit) in WORK.iter().enumerate() {
        if state.media & unit.records != 0 {
            if !has_unit(state.media, index) {
                return Err("partial atomic envelope");
            }
            if !check_order(state.media, index) {
                return Err("durable effect missing a predecessor");
            }
        } else if state.notified & unit_bit(index) != 0 {
            return Err("notification without a durable effect");
        }
    }
    if !matches!(state.phase, Phase::Stopped)
        && has_unit(state.media, SPLIT)
        && !has_unit(state.media, REPLACE_CHILD)
        && !state.parent_edge
    {
        return Err("child recovery lost its parent edge");
    }
    if matches!(state.phase, Phase::Reopening)
        && state.parent_edge
        && (!has_unit(state.media, SPLIT) || has_unit(state.media, REPLACE_CHILD))
    {
        return Err("reopen retained a stale parent edge");
    }
    // Check order inside a physical batch too: equal sets of records alone
    // would miss a same-peer append/overwrite inversion in the merged write.
    if let Phase::Selected(batch) | Phase::Writing(batch) = &state.phase {
        let mut predecessors = state.media;
        for (position, &index) in batch.iter().enumerate() {
            if !check_order(predecessors, index) {
                return Err("batch order misses a predecessor");
            }
            if matches!(mode, Mode::Fair)
                && state.barriers & unit_bit(index) != 0
                && position + 1 != batch.len()
            {
                return Err("successor batched after a barrier");
            }
            predecessors |= WORK[index].records;
        }
    }
    Ok(())
}

fn check_byte_limit(state: &State, max_bytes: usize) -> Result<(), &'static str> {
    if let Phase::Selected(batch) | Phase::Writing(batch) = &state.phase {
        if batch_bytes(batch) > max_bytes && batch.len() != 1 {
            return Err("oversized unit shares a physical batch");
        }
    }
    Ok(())
}

#[test]
fn test_store_local_persistence_fault_model() {
    // Freeze the denominator for this workload and these cut points. A model
    // change that adds or removes a reachable cut must update these counts.
    for (mode, limit, expected_cases) in [
        (Mode::Fifo, BatchLimit::Units(1), 1546),
        (Mode::Fifo, BatchLimit::Units(3), 1496),
        (Mode::Fair, BatchLimit::Units(1), 1970),
        (Mode::Fair, BatchLimit::Units(3), 1553),
        (Mode::Fair, BatchLimit::Bytes(0), 1970),
        (Mode::Fair, BatchLimit::Bytes(1), 1970),
        (Mode::Fair, BatchLimit::Bytes(3), 1759),
        (Mode::Fair, BatchLimit::Bytes(4), 1726),
        (Mode::Fair, BatchLimit::Bytes(8), 1553),
    ] {
        let mut pending = VecDeque::from([State::initial()]);
        let mut seen = HashSet::new();
        let mut cases = 0;
        let mut full_recovery = false;
        let mut independent_reordering = false;
        let mut multiple_units = false;
        while let Some(state) = pending.pop_front() {
            if !seen.insert(state.clone()) {
                continue;
            }
            assert_eq!(check(&state, mode), Ok(()), "{mode:?} {limit:?} {state:?}");
            if let BatchLimit::Bytes(max_bytes) = limit {
                assert_eq!(check_byte_limit(&state, max_bytes), Ok(()), "{state:?}");
            }
            full_recovery |=
                matches!(state.phase, Phase::Reopening) && has_unit(state.media, CLEANUP_PARENT);
            // In the multi-unit case, B can precede A inside the same
            // physical write without producing a B-only media image.
            independent_reordering |= !has_unit(state.media, 0)
                && (has_unit(state.media, 1)
                    || matches!(&state.phase, Phase::Writing(batch) if batch.first() == Some(&1)));
            multiple_units |= matches!(&state.phase, Phase::Writing(batch) if batch.len() > 1);
            pending.extend(state.step(mode, limit));
            let retain_in_flight: &[bool] = match state.phase {
                Phase::Stopped => &[],
                Phase::Writing(_) => &[false, true],
                _ => &[false],
            };
            for &retain in retain_in_flight {
                let image = state.crash(retain);
                assert_eq!(check(&image, mode), Ok(()), "{state:?} retain={retain}");
                pending.push_back(image);
                cases += 1;
            }
        }
        assert!(full_recovery);
        assert_eq!(independent_reordering, matches!(mode, Mode::Fair));
        let allows_multiple = match limit {
            BatchLimit::Units(max_units) => max_units > 1,
            BatchLimit::Bytes(max_bytes) => max_bytes > 1,
        };
        assert_eq!(multiple_units, allows_multiple);
        assert_eq!(cases, expected_cases, "{mode:?} {limit:?}");
        eprintln!(
            "{mode:?}, {limit:?}: {} states, {cases} fault cases checked",
            seen.len()
        );
    }
}

#[test]
fn test_store_local_persistence_fault_oracle_rejects_invalid_recovery() {
    let mut state = State::initial();
    state.media = WORK[0].records | WORK[2].records | WORK[3].records | WORK[SPLIT].records;
    assert_eq!(
        check(&state, Mode::Fair),
        Err("durable effect missing a predecessor")
    );
    state.media |= WORK[1].records;
    assert_eq!(
        check(&state, Mode::Fair),
        Err("child recovery lost its parent edge")
    );
    state.parent_edge = true;
    assert_eq!(check(&state, Mode::Fair), Ok(()));
    state.media &= !(1 << 5);
    assert_eq!(check(&state, Mode::Fair), Err("partial atomic envelope"));
    state.media |= WORK[SPLIT].records;
    state.notified = unit_bit(REPLACE_CHILD);
    assert_eq!(
        check(&state, Mode::Fair),
        Err("notification without a durable effect")
    );

    let mut state = State::initial();
    state.phase = Phase::Selected(vec![2, 0]);
    assert_eq!(
        check(&state, Mode::Fair),
        Err("batch order misses a predecessor")
    );

    state.phase = Phase::Selected(vec![0, 1]);
    assert_eq!(
        check_byte_limit(&state, 1),
        Err("oversized unit shares a physical batch")
    );
    state.phase = Phase::Selected(vec![1]);
    assert_eq!(check_byte_limit(&state, 1), Ok(()));
}
