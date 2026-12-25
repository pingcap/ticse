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

use std::ops::Deref;

use kvengine::ShardMeta;
use raft_proto::eraftpb::{Entry, EntryType};
use raftstore::store::local_metrics::TimeTracker;
use rfengine::{WriteBatch, raft_state_key};

use crate::store::{
    PersistReady, ProposalContext, RaftState, recovery_dependency::DependencyRelease,
};

/// One primary diagnostic reason per ordering barrier. Specific operations
/// take precedence over generic vetoes when they share an envelope.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum BarrierReason {
    UnclassifiedWrite,
    UnpermittedEntry,
    UnknownOwnership,
    ReadyMismatch,
    NoopEntry,
    ConfChange,
    EngineMeta,
    Flush,
    Compaction,
    TxnFile,
    LogTruncate,
    DependencyRelease,
    Snapshot,
    Split,
    Merge,
    KeyspaceChange,
}

impl BarrierReason {
    pub(crate) fn for_entry(entry: &Entry) -> Option<Self> {
        if entry.entry_type != EntryType::EntryNormal {
            Some(Self::ConfChange)
        } else if ProposalContext::allows_independent_peer_persist(&entry.context) {
            None
        } else if entry.data.is_empty() {
            Some(Self::NoopEntry)
        } else {
            Some(Self::UnpermittedEntry)
        }
    }

    // Classification only refines diagnostics. Every ChangeSet stays ordered.
    pub(crate) fn for_change_set(cs: &kvenginepb::ChangeSet) -> Self {
        if cs.has_initial_flush() || cs.has_flush() {
            Self::Flush
        } else if cs.has_compaction() || cs.has_major_compaction() || cs.has_columnar_compaction() {
            Self::Compaction
        } else {
            Self::EngineMeta
        }
    }

    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::UnclassifiedWrite => "unclassified_write",
            Self::UnpermittedEntry => "unpermitted_entry",
            Self::UnknownOwnership => "unknown_ownership",
            Self::ReadyMismatch => "ready_mismatch",
            Self::NoopEntry => "noop_entry",
            Self::ConfChange => "conf_change",
            Self::EngineMeta => "engine_meta",
            Self::Flush => "flush",
            Self::Compaction => "compaction",
            Self::TxnFile => "txn_file",
            Self::LogTruncate => "log_truncate",
            Self::DependencyRelease => "dependency_release",
            Self::Snapshot => "snapshot",
            Self::Split => "split",
            Self::Merge => "merge",
            Self::KeyspaceChange => "keyspace_change",
        }
    }
}

/// Live Raft persistence work whose reordering policy follows every mutation.
///
/// Only the specific audited operations below can remain independently
/// persistable. Borrowing the raw write batch permanently makes this envelope
/// a barrier, even if the caller later overwrites or removes those writes.
/// There is deliberately no mutable dereference or batch-wide permission API.
#[derive(Default)]
pub struct PersistBatch {
    pub(in crate::store) hints: super::io_trace::Hints,
    raft_wb: WriteBatch,
    readies: Vec<PersistReady>,
    raft_wb_entry_trackers: Vec<Vec<TimeTracker>>,
    remove_dependents: Vec<DependencyRelease>,
    barrier: Option<BarrierReason>,
}

/// Pending work determines whether the main worker may hand off an inbox.
pub(super) enum PersistWork {
    Empty,
    ReadyOnly,
    KeepOnMain,
}

/// Only the persistence-worker module may consume the payload and its policy.
pub(super) struct PersistBatchParts {
    pub(super) hints: super::io_trace::Hints,
    pub(super) raft_wb: WriteBatch,
    pub(super) readies: Vec<PersistReady>,
    pub(super) raft_wb_entry_trackers: Vec<Vec<TimeTracker>>,
    pub(super) remove_dependents: Vec<DependencyRelease>,
    pub(super) barrier: Option<BarrierReason>,
}

impl PersistBatch {
    /// Starts a new, empty persistence envelope.
    pub fn new() -> Self {
        Self::default()
    }

    /// Borrows arbitrary writes while conservatively retaining submission
    /// order.
    ///
    /// Classification happens before the mutable borrow. A permitted log added
    /// before or after this borrow cannot authorize the caller's metadata
    /// writes.
    pub fn unclassified_writes(&mut self) -> &mut WriteBatch {
        self.require_barrier(BarrierReason::UnclassifiedWrite);
        &mut self.raft_wb
    }

    /// Preserves this complete envelope's position in the Store's IO queue.
    pub(crate) fn require_barrier(&mut self, reason: BarrierReason) {
        self.barrier = self.barrier.max(Some(reason));
    }

    /// Reports whether this envelope must retain its original ordering.
    #[cfg(test)]
    pub fn is_barrier(&self) -> bool {
        self.barrier.is_some()
    }

    /// Includes notification-only and dependency-only work, and explicit
    /// fences.
    pub fn has_work(&self) -> bool {
        !matches!(self.work(), PersistWork::Empty)
    }

    /// Classify every field here so submission and auxiliary handoff cannot
    /// disagree when a new post-persist action is added.
    pub(super) fn work(&self) -> PersistWork {
        let Self {
            hints: _,
            raft_wb,
            readies,
            raft_wb_entry_trackers,
            remove_dependents,
            barrier,
        } = self;
        // Trackers only annotate pending Readies.
        debug_assert_eq!(raft_wb_entry_trackers.len(), readies.len());
        if !raft_wb.is_empty() || !remove_dependents.is_empty() || barrier.is_some() {
            PersistWork::KeepOnMain
        } else if readies.is_empty() {
            PersistWork::Empty
        } else {
            PersistWork::ReadyOnly
        }
    }

    /// Appends one peer's log, accepting only the understood entry permission.
    ///
    /// Check the raw context before rfengine reduces it to its stored byte.
    /// Permission applies to this log only, never to other writes in the batch.
    pub fn append_raft_log(
        &mut self,
        peer_id: u64,
        region_id: u64,
        keyspace_id: u32,
        entry: &Entry,
    ) -> i64 {
        self.hints.observe(keyspace_id, entry, false);
        if let Some(reason) = BarrierReason::for_entry(entry) {
            self.require_barrier(reason);
        } else if ProposalContext::is_independent_switch(&entry.context) {
            crate::store::metrics::PERMITTED_SWITCH_APPENDS.inc();
        }
        self.raft_wb
            .append_raft_log(peer_id, region_id, keyspace_id, entry)
    }

    /// Writes the ordinary Raft progress record for this peer only.
    ///
    /// The fixed state key and typed value cannot introduce metadata for
    /// another peer or a shared object. Snapshot and lifecycle callers
    /// retain their veto.
    pub fn write_raft_state(&mut self, peer_id: u64, meta: &ShardMeta, raft_state: &RaftState) {
        self.raft_wb.set_state(
            peer_id,
            meta.id,
            meta.range.keyspace_id,
            &raft_state_key(meta.ver),
            &raft_state.marshal(),
        );
    }

    /// Records the existing per-peer Raft continuation and its tracker group.
    ///
    /// A Ready without new logs is an explicitly classified operation, rather
    /// than an empty-log permission check. Messages must belong to that peer;
    /// arbitrary post-persist actions use their own conservative entry points.
    pub fn record_ready(&mut self, ready: PersistReady, trackers: Vec<TimeTracker>) {
        // Keep this exhaustive so a new continuation field requires a policy
        // choice here, rather than inheriting the current permission silently.
        let PersistReady {
            region_id,
            peer_id,
            keyspace_id: _,
            ready_number: _,
            check_merge_after_persist,
            _commit_idx: _,
            raft_messages,
        } = &ready;
        if *check_merge_after_persist {
            self.require_barrier(BarrierReason::Merge);
        }
        if raft_messages.iter().any(|message| {
            message.region_id != *region_id || message.get_from_peer().id != *peer_id
        }) {
            self.require_barrier(BarrierReason::ReadyMismatch);
        }
        self.readies.push(ready);
        self.raft_wb_entry_trackers.push(trackers);
    }

    /// Releases a recovery dependency only after this barrier has persisted.
    pub(in crate::store) fn defer_remove_dependent(&mut self, release: DependencyRelease) {
        self.require_barrier(BarrierReason::DependencyRelease);
        self.remove_dependents.push(release);
    }

    /// Writes a single peer's batch and returns its persistence
    /// acknowledgement.
    #[cfg(test)]
    pub(crate) fn persist_single_ready(self, engine: &rfengine::RfEngine) -> PersistReady {
        use std::convert::TryInto;

        let [ready]: [PersistReady; 1] = self.readies.try_into().expect("expected one Ready");
        engine.write(self.raft_wb).unwrap();
        ready
    }

    pub(super) fn into_parts(self) -> PersistBatchParts {
        let Self {
            raft_wb,
            readies,
            raft_wb_entry_trackers,
            remove_dependents,
            barrier,
            hints,
        } = self;
        PersistBatchParts {
            hints,
            raft_wb,
            readies,
            raft_wb_entry_trackers,
            remove_dependents,
            barrier,
        }
    }
}

impl Deref for PersistBatch {
    type Target = WriteBatch;

    fn deref(&self) -> &Self::Target {
        &self.raft_wb
    }
}

#[cfg(test)]
mod tests {
    use std::mem;

    use kvproto::{metapb, raft_serverpb::RaftMessage};

    use super::*;

    fn permitted_entry(index: u64) -> Entry {
        Entry {
            index,
            term: 1,
            context: ProposalContext::INDEPENDENT_PEER_PERSIST.to_vec().into(),
            ..Default::default()
        }
    }

    #[test]
    fn test_change_set_reasons_always_require_ordering() {
        use BarrierReason::{Compaction, EngineMeta, Flush};
        use kvenginepb::ChangeSet;

        let mut cs = ChangeSet::default();
        assert_eq!(BarrierReason::for_change_set(&cs), EngineMeta);
        cs.mut_flush();
        assert_eq!(BarrierReason::for_change_set(&cs), Flush);
        cs = ChangeSet::default();
        cs.mut_initial_flush();
        assert_eq!(BarrierReason::for_change_set(&cs), Flush);
        cs = ChangeSet::default();
        cs.mut_compaction().size_driven_rewrite = true;
        assert_eq!(BarrierReason::for_change_set(&cs), Compaction);
        cs = ChangeSet::default();
        cs.mut_major_compaction();
        assert_eq!(BarrierReason::for_change_set(&cs), Compaction);
        cs = ChangeSet::default();
        cs.mut_columnar_compaction();
        assert_eq!(BarrierReason::for_change_set(&cs), Compaction);
    }

    #[test]
    fn test_barrier_survives_clearing_last_maintenance_write() {
        use kvproto::raft_cmdpb::RaftCmdRequest;
        use protobuf::Message;

        let mut cs = kvengine::new_change_set(100, 1);
        cs.mut_flush().version = 2;
        cs.mut_flush().mut_l0_create().id = 60;
        let mut builder = crate::store::rlog::CustomBuilder::new();
        builder.set_change_set(&cs);
        let mut req = RaftCmdRequest::default();
        req.mut_header().set_region_id(100);
        req.set_custom_request(builder.build());
        let mut legacy = permitted_entry(1);
        legacy.context = vec![0x88].into();
        legacy.data = req.write_to_bytes().unwrap().into();

        let mut batch = PersistBatch::new();
        batch.append_raft_log(10, 100, 42, &legacy);
        assert_eq!(batch.barrier, Some(BarrierReason::UnpermittedEntry));
        batch.unclassified_writes().clear_peer(10);
        assert!(batch.raft_wb.is_empty());
        assert!(batch.is_barrier());
        assert!(matches!(batch.work(), PersistWork::KeepOnMain));
        assert!(batch.has_work());
    }

    #[test]
    fn test_unclassified_metadata_keeps_barrier_after_permitted_logs_and_overwrite() {
        for metadata_first in [false, true] {
            let mut batch = PersistBatch::new();
            if !metadata_first {
                batch.append_raft_log(10, 100, 42, &permitted_entry(1));
            }
            batch
                .unclassified_writes()
                .set_state(20, 200, 44, b"shared-state", b"first");
            if metadata_first {
                batch.append_raft_log(10, 100, 42, &permitted_entry(1));
            }
            assert!(batch.is_barrier());
            // Removing the originally unclassified peer must not erase the veto.
            batch.unclassified_writes().clear_peer(20);
            batch.append_raft_log(10, 100, 42, &permitted_entry(2));
            batch
                .unclassified_writes()
                .truncate_raft_log(10, 100, 42, 1);
            assert!(batch.into_parts().barrier.is_some());
        }
    }

    #[test]
    fn test_unclassified_no_log_batch_with_known_ownership_is_barrier() {
        let mut batch = PersistBatch::new();
        batch
            .unclassified_writes()
            .set_state(10, 100, 42, b"shared-state", b"value");
        assert!(batch.has_work());
        let parts = batch.into_parts();
        assert!(parts.barrier.is_some());
        assert_eq!(
            parts.raft_wb.get_state(10, b"shared-state"),
            Some(&b"value"[..])
        );
        parts
            .raft_wb
            .read_peer_logs(10, |logs| assert!(logs.is_empty()));
    }

    #[test]
    fn test_raw_batch_merge_never_clears_barrier_or_post_persist_work() {
        for (raw_first, dependency) in [(false, false), (false, true), (true, false), (true, true)]
        {
            let mut imported = WriteBatch::new();
            imported.set_state(20, 200, 44, b"shared-state", b"value");
            let mut merged = PersistBatch::new();
            let release = DependencyRelease::test_release(100, 200);
            if dependency {
                merged.defer_remove_dependent(release);
            }
            if !raw_first {
                merged.append_raft_log(10, 100, 42, &permitted_entry(1));
            }
            merged.unclassified_writes().merge_write_batch(imported);
            if raw_first {
                merged.append_raft_log(10, 100, 42, &permitted_entry(1));
            }
            // Even an empty raw import cannot reclassify the existing work.
            merged
                .unclassified_writes()
                .merge_write_batch(WriteBatch::new());
            merged.append_raft_log(20, 200, 44, &permitted_entry(1));
            let parts = merged.into_parts();
            assert!(parts.barrier.is_some());
            assert_eq!(parts.raft_wb.len(), 2);
            assert_eq!(
                parts.raft_wb.get_state(20, b"shared-state"),
                Some(&b"value"[..])
            );
            assert_eq!(
                parts.remove_dependents,
                if dependency { vec![release] } else { vec![] },
            );
        }
        let mut dependency_only = PersistBatch::new();
        let release = DependencyRelease::test_release(100, 200);
        dependency_only.defer_remove_dependent(release);
        let parts = dependency_only.into_parts();
        assert!(parts.raft_wb.is_empty());
        assert!(parts.barrier.is_some());
        assert_eq!(parts.remove_dependents, vec![release]);
    }

    #[test]
    fn test_take_moves_ordering_policy_with_payload_before_starting_new_batch() {
        let mut pending = PersistBatch::new();
        pending
            .unclassified_writes()
            .set_state(10, 100, 42, b"shared-state", b"value");
        let submitted = mem::take(&mut pending).into_parts();
        assert!(submitted.barrier.is_some());
        assert_eq!(submitted.raft_wb.len(), 1);
        assert!(!pending.has_work());
        pending.append_raft_log(20, 200, 44, &permitted_entry(1));
        assert!(!pending.is_barrier());
    }

    #[test]
    fn test_replacing_or_resetting_raw_writes_cannot_reset_envelope_policy() {
        for replace in [false, true] {
            let mut pending = PersistBatch::new();
            let raw = pending.unclassified_writes();
            raw.set_state(10, 100, 42, b"shared-state", b"value");
            if replace {
                let removed = mem::take(raw);
                assert_eq!(removed.len(), 1);
            } else {
                raw.reset();
            }
            assert!(pending.is_empty());
            assert!(pending.has_work());
            pending.append_raft_log(20, 200, 44, &permitted_entry(1));
            assert!(pending.into_parts().barrier.is_some());
        }
    }

    #[test]
    fn test_ready_only_operation_cannot_authorize_unclassified_metadata() {
        for mismatched_message in [false, true] {
            let mut batch = PersistBatch::new();
            let mut from_peer = metapb::Peer::default();
            from_peer.id = if mismatched_message { 20 } else { 10 };
            let mut message = RaftMessage::default();
            message.set_region_id(100);
            message.set_from_peer(from_peer);
            batch.record_ready(
                PersistReady {
                    region_id: 100,
                    peer_id: 10,
                    keyspace_id: 42,
                    ready_number: 1,
                    check_merge_after_persist: false,
                    _commit_idx: 0,
                    raft_messages: vec![message],
                },
                vec![],
            );
            assert!(batch.has_work());
            assert_eq!(batch.is_barrier(), mismatched_message);
            batch
                .unclassified_writes()
                .set_state(10, 100, 42, b"shared-state", b"value");
            let parts = batch.into_parts();
            assert!(parts.barrier.is_some());
            assert_eq!(parts.readies.len(), 1);
            assert_eq!(parts.raft_wb_entry_trackers.len(), 1);
        }
    }
}
