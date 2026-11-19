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
use kvproto::raft_cmdpb::RaftCmdRequest;
use protobuf::Message;
use raft_proto::eraftpb::{Entry, EntryType};
use raftstore::store::local_metrics::TimeTracker;
use rfengine::{WriteBatch, raft_state_key};

use crate::store::{
    PersistReady, ProposalContext, RaftState,
    recovery_dependency::DependencyRelease,
    rlog::{CustomRaftLog, CustomRaftLogType},
};

const MAX_CLASSIFIED_ENTRY_BYTES: usize = 64 * 1024;

/// One primary diagnostic reason per ordering barrier. Specific operations
/// take precedence over generic vetoes when they share an envelope.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum BarrierReason {
    UnclassifiedWrite,
    UnpermittedEntry(&'static str),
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
    /// The append-only marker leaves the committed-entry ordering policy
    /// intact.
    pub(crate) fn for_append(entry: &Entry) -> Option<Self> {
        if entry.entry_type == EntryType::EntryNormal
            && !entry.data.is_empty()
            && ProposalContext::allows_independent_engine_meta_append(&entry.context)
        {
            return None;
        }
        Self::for_entry(entry)
    }

    pub(crate) fn for_entry(entry: &Entry) -> Option<Self> {
        if entry.entry_type != EntryType::EntryNormal {
            Some(Self::ConfChange)
        } else if ProposalContext::allows_independent_peer_persist(&entry.context)
            || ProposalContext::allows_independent_memtable_switch(&entry.context)
        {
            None
        } else if entry.data.is_empty() {
            Some(Self::NoopEntry)
        } else {
            Some(Self::UnpermittedEntry(unpermitted_operation(entry)))
        }
    }

    pub(super) fn operation(self) -> &'static str {
        match self {
            Self::UnpermittedEntry(operation) => operation,
            _ => "none",
        }
    }

    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::UnclassifiedWrite => "unclassified_write",
            Self::UnpermittedEntry(_) => "unpermitted_entry",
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

/// Classify diagnostic data without reading encrypted bodies or cloning large
/// logs.
fn unpermitted_operation(entry: &Entry) -> &'static str {
    if entry.context.len() > 1 {
        return "unknown";
    }
    if matches!(&entry.context[..], [flags] if flags & ProposalContext::ENCRYPTED.bits() != 0) {
        return "encrypted";
    }
    if entry.data.len() > MAX_CLASSIFIED_ENTRY_BYTES {
        return "large";
    }
    let mut req = RaftCmdRequest::default();
    if req.merge_from_bytes(&entry.data).is_err() {
        return "unknown";
    }
    if req.has_admin_request() {
        return "admin";
    }
    if !req.has_custom_request() {
        return "ordinary_request";
    }
    let data = req.get_custom_request().get_data();
    match data.first().copied() {
        Some(ty) if ty == CustomRaftLogType::SwitchMemTable as u8 => {
            // Match the same wire envelope as the separately tested switch control.
            if allow_memtable_switch(&req) {
                "plain_memtable_switch"
            } else {
                "other_memtable_switch"
            }
        }
        Some(ty) if ty == CustomRaftLogType::EngineMeta as u8 => engine_meta_operation(data),
        Some(ty) if ty == CustomRaftLogType::TxnFileRef as u8 => "txn_file",
        Some(ty) if ty == CustomRaftLogType::TriggerTrimOverBound as u8 => "trim_over_bound",
        Some(ty) if ty == CustomRaftLogType::Prewrite as u8 => "prewrite",
        Some(ty) if ty == CustomRaftLogType::Commit as u8 => "commit",
        Some(ty) if ty == CustomRaftLogType::Rollback as u8 => "rollback",
        Some(ty) if ty == CustomRaftLogType::ResolveLock as u8 => "resolve_lock",
        Some(ty) if ty == CustomRaftLogType::OnePc as u8 => "one_pc",
        Some(ty) if ty == CustomRaftLogType::PessimisticLock as u8 => "pessimistic_lock",
        Some(ty) if ty == CustomRaftLogType::PessimisticRollback as u8 => "pessimistic_rollback",
        _ => "other_custom",
    }
}

fn engine_meta_operation(data: &[u8]) -> &'static str {
    let [_, 0, ..] = data else {
        return "engine_meta_unknown";
    };
    let Ok(change) = CustomRaftLog::new_from_data(data).get_change_set() else {
        return "engine_meta_unknown";
    };
    // Keep recovery-affecting changes identifiable even when they also carry
    // ordinary file changes.
    if change.has_initial_flush() || change.has_snapshot() || change.has_restore_shard() {
        "engine_meta_recovery"
    } else if change.has_split() || change.has_ingest_files() || change.get_shard_delete() {
        "engine_meta_lifecycle"
    } else if !change.get_property_key().is_empty() {
        "engine_meta_property"
    } else if change.has_compaction()
        || change.has_major_compaction()
        || change.has_columnar_compaction()
    {
        if change.has_flush() {
            "engine_meta_mixed"
        } else {
            "engine_meta_compaction"
        }
    } else if change.has_flush() {
        "engine_meta_flush"
    } else {
        "engine_meta_other"
    }
}

/// Allow one same-shard flush or compaction field with an ordinary routing
/// header. Its committed preprocessing keeps the original store barrier.
pub(crate) fn allow_engine_meta_append(
    req: &RaftCmdRequest,
    allow_flush: bool,
    allow_compaction: bool,
) -> bool {
    if !(allow_flush || allow_compaction) {
        return false;
    }
    let data = req.get_custom_request().get_data();
    if !matches!(data, [ty, 0, ..] if *ty == CustomRaftLogType::EngineMeta as u8)
        || req.compute_size() as usize > MAX_CLASSIFIED_ENTRY_BYTES
    {
        return false;
    }
    let Ok(change) = CustomRaftLog::new_from_data(data).get_change_set() else {
        return false;
    };
    let header = req.get_header();
    if change.get_shard_id() == 0
        || change.get_shard_id() != header.get_region_id()
        || change.get_shard_ver() != header.get_region_epoch().get_version()
        || !is_routed_custom_request(req)
    {
        return false;
    }
    let mut ordinary = kvenginepb::ChangeSet::new();
    ordinary.set_shard_id(change.get_shard_id());
    ordinary.set_shard_ver(change.get_shard_ver());
    ordinary.set_sequence(change.get_sequence());
    if allow_flush
        && change.has_flush()
        && change
            .get_flush()
            .get_unknown_fields()
            .iter()
            .next()
            .is_none()
    {
        ordinary.set_flush(change.get_flush().clone());
    } else if allow_compaction
        && change.has_compaction()
        && !change.get_compaction().get_conflicted()
        && change
            .get_compaction()
            .get_unknown_fields()
            .iter()
            .next()
            .is_none()
    {
        ordinary.set_compaction(change.get_compaction().clone());
    } else {
        return false;
    }
    change == ordinary
}

/// Permit only the previously audited ordinary switch envelope after proposal
/// hooks.
pub(crate) fn allow_memtable_switch(req: &RaftCmdRequest) -> bool {
    let data = req.get_custom_request().get_data();
    matches!(data, [ty, 0, _, _, _, _, _, _, _, _] if *ty == CustomRaftLogType::SwitchMemTable as u8)
        && is_routed_custom_request(req)
}

fn is_routed_custom_request(req: &RaftCmdRequest) -> bool {
    let header = req.get_header();
    let mut expected = RaftCmdRequest::default();
    let routing = expected.mut_header();
    routing.set_region_id(header.get_region_id());
    routing.set_term(header.get_term());
    routing.set_peer(header.get_peer().clone());
    routing.set_region_epoch(header.get_region_epoch().clone());
    expected
        .mut_custom_request()
        .set_data(req.get_custom_request().get_data().to_vec());
    req == &expected
}

/// Live Raft persistence work whose reordering policy follows every mutation.
///
/// Only the specific audited operations below can remain independently
/// persistable. Borrowing the raw write batch permanently makes this envelope
/// a barrier, even if the caller later overwrites or removes those writes.
/// There is deliberately no mutable dereference or batch-wide permission API.
#[derive(Default)]
pub struct PersistBatch {
    raft_wb: WriteBatch,
    readies: Vec<PersistReady>,
    raft_wb_entry_trackers: Vec<Vec<TimeTracker>>,
    remove_dependents: Vec<DependencyRelease>,
    barrier: Option<BarrierReason>,
}

/// Only the persistence-worker module may consume the payload and its policy.
pub(super) struct PersistBatchParts {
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
        self.barrier = match (self.barrier, reason) {
            (Some(BarrierReason::UnpermittedEntry(a)), BarrierReason::UnpermittedEntry(b))
                if a != b =>
            {
                Some(BarrierReason::UnpermittedEntry("mixed"))
            }
            _ => self.barrier.max(Some(reason)),
        };
    }

    /// Reports whether this envelope must retain its original ordering.
    #[cfg(test)]
    pub fn is_barrier(&self) -> bool {
        self.barrier.is_some()
    }

    /// Includes notification-only and dependency-only work, and explicit
    /// fences.
    pub fn has_work(&self) -> bool {
        !self.raft_wb.is_empty()
            || !self.readies.is_empty()
            || !self.remove_dependents.is_empty()
            || self.barrier.is_some()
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
        if let Some(reason) = BarrierReason::for_append(entry) {
            self.require_barrier(reason);
        } else if ProposalContext::allows_independent_engine_meta_append(&entry.context) {
            super::fair_metrics::observe_independent_engine_meta_append(unpermitted_operation(
                entry,
            ));
        } else if ProposalContext::allows_independent_memtable_switch(&entry.context) {
            super::fair_metrics::observe_independent_memtable_switch_append();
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
            _commit_idx: _,
            raft_messages,
        } = &ready;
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

    pub(super) fn into_parts(self) -> PersistBatchParts {
        let Self {
            raft_wb,
            readies,
            raft_wb_entry_trackers,
            remove_dependents,
            barrier,
        } = self;
        PersistBatchParts {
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
    fn test_unpermitted_operation_accounts_for_the_whole_envelope() {
        let mut switch = RaftCmdRequest::default();
        switch.mut_header().set_region_id(100);
        switch.mut_header().mut_peer().set_id(10);
        switch.mut_header().mut_region_epoch().set_version(1);
        switch.mut_custom_request().set_data(vec![
            CustomRaftLogType::SwitchMemTable as u8,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
        ]);
        let switch_entry = Entry {
            index: 1,
            term: 1,
            data: switch.write_to_bytes().unwrap().into(),
            ..Default::default()
        };
        assert!(allow_memtable_switch(&switch));
        let mut marked = switch_entry.clone();
        marked.context = ProposalContext::INDEPENDENT_MEMTABLE_SWITCH.to_vec().into();
        assert!(BarrierReason::for_append(&marked).is_none());
        assert!(BarrierReason::for_entry(&marked).is_none());
        marked.context = (ProposalContext::INDEPENDENT_MEMTABLE_SWITCH
            | ProposalContext::INDEPENDENT_ENGINE_META_APPEND
            | ProposalContext::PRE_PROCESS)
            .to_vec()
            .into();
        assert!(BarrierReason::for_append(&marked).is_some());
        let mut batch = PersistBatch::new();
        batch.append_raft_log(10, 100, 42, &switch_entry);
        batch.append_raft_log(11, 101, 43, &switch_entry);
        assert_eq!(batch.barrier.unwrap().operation(), "plain_memtable_switch");

        switch.mut_header().set_sync_log(true);
        let extended = Entry {
            index: 2,
            data: switch.write_to_bytes().unwrap().into(),
            ..switch_entry
        };
        let extended_reason = BarrierReason::for_entry(&extended).unwrap();
        assert_eq!(extended_reason.operation(), "other_memtable_switch");
        batch.append_raft_log(10, 100, 42, &extended);
        assert_eq!(batch.barrier.unwrap().operation(), "mixed");
        batch.require_barrier(extended_reason);
        assert_eq!(batch.barrier.unwrap().operation(), "mixed");
        batch.require_barrier(BarrierReason::Snapshot);
        assert_eq!(batch.barrier, Some(BarrierReason::Snapshot));
    }

    #[test]
    fn test_unpermitted_engine_meta_distinguishes_flush_and_compaction() {
        let mut change = kvenginepb::ChangeSet::new();
        let classify = |change: &kvenginepb::ChangeSet| {
            let mut data = vec![CustomRaftLogType::EngineMeta as u8, 0];
            data.extend(change.write_to_bytes().unwrap());
            engine_meta_operation(&data)
        };
        change.mut_flush();
        assert_eq!(classify(&change), "engine_meta_flush");
        change.mut_compaction();
        assert_eq!(classify(&change), "engine_meta_mixed");
        change.clear_flush();
        assert_eq!(classify(&change), "engine_meta_compaction");
        change.mut_initial_flush();
        assert_eq!(classify(&change), "engine_meta_recovery");
        assert_eq!(
            engine_meta_operation(&[CustomRaftLogType::EngineMeta as u8]),
            "engine_meta_unknown"
        );
    }

    #[test]
    fn test_engine_meta_append_permission_retains_committed_ordering() {
        let command = |change: &kvenginepb::ChangeSet| {
            let mut req = RaftCmdRequest::default();
            req.mut_header().set_region_id(100);
            req.mut_header().mut_peer().set_id(10);
            req.mut_header().mut_region_epoch().set_version(1);
            let mut data = vec![CustomRaftLogType::EngineMeta as u8, 0];
            data.extend(change.write_to_bytes().unwrap());
            req.mut_custom_request().set_data(data);
            req
        };
        let mut change = kvenginepb::ChangeSet::new();
        change.set_shard_id(100);
        change.set_shard_ver(1);
        change.mut_flush();
        let flush = command(&change);
        assert!(allow_engine_meta_append(&flush, true, false));
        assert!(!allow_engine_meta_append(&flush, false, true));

        let marker = ProposalContext::PRE_PROCESS | ProposalContext::INDEPENDENT_ENGINE_META_APPEND;
        let entry = Entry {
            index: 1,
            term: 1,
            context: marker.to_vec().into(),
            data: flush.write_to_bytes().unwrap().into(),
            ..Default::default()
        };
        assert!(BarrierReason::for_append(&entry).is_none());
        let mut pending = PersistBatch::new();
        pending.append_raft_log(10, 100, 42, &entry);
        assert!(!pending.is_barrier());
        let committed = BarrierReason::for_entry(&entry).unwrap();
        pending.require_barrier(committed);
        assert!(pending.is_barrier());

        let malformed = Entry {
            context: vec![marker.bits(), 0].into(),
            ..entry
        };
        assert!(BarrierReason::for_append(&malformed).is_some());
        change.mut_compaction();
        assert!(!allow_engine_meta_append(&command(&change), true, true));
        change.clear_flush();
        assert!(allow_engine_meta_append(&command(&change), false, true));
        change.mut_initial_flush();
        assert!(!allow_engine_meta_append(&command(&change), true, true));
        change.clear_initial_flush();
        let mut foreign = command(&change);
        foreign.mut_header().set_region_id(101);
        assert!(!allow_engine_meta_append(&foreign, false, true));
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
