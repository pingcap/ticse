// Copyright 2026 PingCAP, Inc.

//! Bounded, read-only Raft suffix evidence for a witness. The async
//! read worker returns the entire captured range or Unknown. A Store owner
//! selector must also capture every pending metadata WriteBatch, project the
//! suffix, and fund the complete IO plan before Raft can step.

use std::fmt;

use kvproto::metapb::RegionEpoch;
use protobuf::Message;
use raft::{StateRole, eraftpb::Entry};
use rfengine::{MAX_PREPAID_WAL_BATCH_SIZE, RfEngine};
use uuid::Uuid;

use super::Peer;

/// A finite scan cannot turn an unbounded retained history into an IO quote.
/// A larger or incomplete suffix remains Unknown until ordinary progress or
/// snapshot recovery shortens it.
pub(crate) const MAX_WITNESS_SUFFIX_ENTRIES: u64 = 1024;
pub(crate) const MAX_WITNESS_SUFFIX_ENCODED_BYTES: u64 = MAX_PREPAID_WAL_BATCH_SIZE;

/// The exact local image against which an async suffix result is valid.
/// `fetch_generation` changes on storage replacement, including snapshots.
#[derive(Clone, Debug, PartialEq)]
struct WitnessSuffixIdentity {
    local_recovery: bool,
    role: StateRole,
    region_id: u64,
    peer_id: u64,
    fetch_generation: Uuid,
    term: u64,
    epoch: RegionEpoch,
    base_index: u64,
    preprocessed_index: u64,
    truncated_index: u64,
    truncated_term: u64,
    committed_index: u64,
    last_index: u64,
    last_term: u64,
}

impl WitnessSuffixIdentity {
    /// Capture a stable W, restricted to followers for Full drain admission.
    /// The storage preprocessing cursor cannot exceed commit. The peer's
    /// runtime cursor can trail that durable/queued Store cursor after restart
    /// or ordinary non-metadata entries; it must never be ahead of it.
    fn capture(peer: &Peer, local_recovery: bool) -> Option<Self> {
        if !peer.is_witness()
            || (!local_recovery && peer.get_role() != StateRole::Follower)
            || peer.pending_remove
            || !peer.is_initialized()
            || peer.is_applying_snapshot()
        {
            return None;
        }
        let storage = peer.get_store();
        let preprocessed_index = storage.raft_state.last_preprocessed_index;
        let read_base = if local_recovery {
            storage.applied_index()
        } else {
            preprocessed_index
        };
        let committed_index = storage.commit_index();
        let last_index = storage.last_index();
        if peer.preprocessed_index > preprocessed_index
            || preprocessed_index > committed_index
            || committed_index > last_index
            || storage.truncated_index() > preprocessed_index
            || read_base > preprocessed_index
            || storage.truncated_index() > read_base
            || peer.term() != storage.raft_state.term
            || peer.raft_group.raft.raft_log.committed != committed_index
            || peer.raft_group.raft.raft_log.last_index() != last_index
            || peer.raft_group.raft.raft_log.last_term() != storage.last_term()
        {
            return None;
        }
        Some(Self {
            local_recovery,
            role: peer.get_role(),
            region_id: peer.region_id,
            peer_id: peer.peer.get_id(),
            fetch_generation: storage.fetch_generation,
            term: peer.term(),
            epoch: peer.get_preprocessed_region().get_region_epoch().clone(),
            base_index: read_base,
            preprocessed_index,
            truncated_index: storage.truncated_index(),
            truncated_term: storage.truncated_term(),
            committed_index,
            last_index,
            last_term: storage.last_term(),
        })
    }

    fn matches_current(&self, peer: &Peer) -> bool {
        Self::capture(peer, self.local_recovery).as_ref() == Some(self)
    }
}

/// One bounded read request. Full drain admission reads from preprocessing;
/// local recovery includes the unapplied control backlog. Neither caller can
/// request an arbitrary shorter slice and mistake it for complete evidence.
#[derive(Clone, Debug, PartialEq)]
pub struct WitnessSuffixRequest {
    identity: WitnessSuffixIdentity,
    max_entries: u64,
    max_encoded_bytes: u64,
}

impl WitnessSuffixRequest {
    /// Capture a complete bounded suffix from a stable follower W. The
    /// storage preprocessing cursor is authoritative; the runtime cursor may
    /// trail after restart but must not lead it.
    pub(crate) fn capture(peer: &Peer, max_entries: u64, max_encoded_bytes: u64) -> Option<Self> {
        Self::capture_with_role(peer, max_entries, max_encoded_bytes, false)
    }

    /// Capture a stable W in any Raft role before local control dispatch. This
    /// can resume an election or temporary leader whose prior Ready persisted
    /// before resource pressure appeared. Role changes invalidate the result.
    /// Reads from the applied cursor so older Store callbacks are also checked.
    pub(crate) fn capture_recovery(
        peer: &Peer,
        max_entries: u64,
        max_encoded_bytes: u64,
    ) -> Option<Self> {
        Self::capture_with_role(peer, max_entries, max_encoded_bytes, true)
    }

    fn capture_with_role(
        peer: &Peer,
        max_entries: u64,
        max_encoded_bytes: u64,
        local_recovery: bool,
    ) -> Option<Self> {
        if !(1..=MAX_WITNESS_SUFFIX_ENTRIES).contains(&max_entries)
            || !(1..=MAX_WITNESS_SUFFIX_ENCODED_BYTES).contains(&max_encoded_bytes)
        {
            return None;
        }
        let identity = WitnessSuffixIdentity::capture(peer, local_recovery)?;
        let count = identity.last_index.checked_sub(identity.base_index)?;
        if count > max_entries || identity.last_index.checked_add(1).is_none() {
            return None;
        }
        Some(Self {
            identity,
            max_entries,
            max_encoded_bytes,
        })
    }

    /// Sync IO is allowed here because the caller is the async read worker.
    /// Raft-rs's `FetchLogs` callback is deliberately not used: it is
    /// leader-only and may change Raft progress.
    pub(crate) fn fetch(self, raft: &RfEngine) -> WitnessSuffixFetch {
        let base_term = if self.identity.base_index == self.identity.truncated_index {
            Some(self.identity.truncated_term)
        } else if self.identity.base_index == self.identity.last_index {
            Some(self.identity.last_term)
        } else {
            raft.get_term(self.identity.peer_id, self.identity.base_index)
        };
        let Some(base_term) = base_term.filter(|term| *term > 0) else {
            return WitnessSuffixFetch::Unknown(self);
        };
        let Some(low) = self.identity.base_index.checked_add(1) else {
            return WitnessSuffixFetch::Unknown(self);
        };
        let Some(high) = self.identity.last_index.checked_add(1) else {
            return WitnessSuffixFetch::Unknown(self);
        };
        let Some(count) = self
            .identity
            .last_index
            .checked_sub(self.identity.base_index)
        else {
            return WitnessSuffixFetch::Unknown(self);
        };
        if count == 0 {
            return WitnessSuffixFetch::Complete {
                request: self,
                evidence: WitnessSuffixEntries {
                    base_index: low - 1,
                    base_term,
                    entries: Vec::new(),
                    #[cfg(test)]
                    encoded_bytes: 0,
                },
            };
        }
        if low <= self.identity.truncated_index || count > self.max_entries {
            return WitnessSuffixFetch::Unknown(self);
        }
        let mut entries = Vec::with_capacity(count as usize);
        let read = raft.fetch_raft_entries_to_bounded(
            self.identity.peer_id,
            low,
            high,
            self.max_encoded_bytes as usize,
            &mut entries,
        );
        if read.ok() != Some(count as usize) || entries.len() != count as usize {
            return WitnessSuffixFetch::Unknown(self);
        }
        let mut encoded_bytes = 0u64;
        for (offset, entry) in entries.iter().enumerate() {
            if entry.index != low + offset as u64 || entry.term == 0 {
                return WitnessSuffixFetch::Unknown(self);
            }
            let Some(total) = encoded_bytes.checked_add(entry.compute_size() as u64) else {
                return WitnessSuffixFetch::Unknown(self);
            };
            if total > self.max_encoded_bytes {
                return WitnessSuffixFetch::Unknown(self);
            }
            encoded_bytes = total;
        }
        if entries
            .last()
            .is_none_or(|entry| entry.term != self.identity.last_term)
        {
            return WitnessSuffixFetch::Unknown(self);
        }
        WitnessSuffixFetch::Complete {
            request: self,
            evidence: WitnessSuffixEntries {
                base_index: low - 1,
                base_term,
                entries,
                #[cfg(test)]
                encoded_bytes,
            },
        }
    }
}

impl fmt::Display for WitnessSuffixRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "region_id={}, peer_id={}, term={}, suffix=[{}, {}]",
            self.identity.region_id,
            self.identity.peer_id,
            self.identity.term,
            self.identity.base_index.saturating_add(1),
            self.identity.last_index,
        )
    }
}

/// Complete raw entries and their protobuf size. This is not a complete Ready
/// or physical IO quote and does not certify ShardMeta durability.
pub struct WitnessSuffixEntries {
    pub(crate) base_index: u64,
    pub(crate) base_term: u64,
    pub(crate) entries: Vec<Entry>,
    /// Test-only visibility into the bounded fetch accounting. Production
    /// admission prices the resulting WriteBatch rather than trusting this
    /// intermediate byte count.
    #[cfg(test)]
    pub(crate) encoded_bytes: u64,
}

/// Read-worker result. It is delivered on a caller-owned channel that is
/// independent of the Store and Peer message receivers paused by pre-step.
pub enum WitnessSuffixFetch {
    Complete {
        request: WitnessSuffixRequest,
        evidence: WitnessSuffixEntries,
    },
    Unknown(WitnessSuffixRequest),
}

impl WitnessSuffixFetch {
    /// Revalidate only the raw log identity. The owner selector separately
    /// captures the complete pending Store metadata overlay under
    /// `WitnessMetadataAdmission`, project the suffix, and reserve all IO.
    /// This method alone never authorizes stepping an arriving message.
    pub(crate) fn into_entries_if_identity_current(
        self,
        expected: &WitnessSuffixRequest,
        peer: &Peer,
    ) -> Option<WitnessSuffixEntries> {
        match self {
            Self::Complete { request, evidence }
                if &request == expected && request.identity.matches_current(peer) =>
            {
                Some(evidence)
            }
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{fs, sync::mpsc::sync_channel, time::Duration};

    use kvproto::metapb::RegionEpoch;
    use raft_proto::eraftpb::Entry;
    use rfengine::{RfEngineConfig, WriteBatch};
    use test_util::eventually;
    use tikv_util::{config::ReadableSize, worker::Runnable};

    use super::*;
    use crate::store::{AsyncReadNotifier, FetchedLogs, ReadRunner, ReadTask};

    struct PanicNotifier;

    impl AsyncReadNotifier for PanicNotifier {
        fn notify_logs_fetched(&self, _region_id: u64, _fetched: FetchedLogs) {
            panic!("follower-W evidence must not enter the Raft callback");
        }
    }

    fn request(last_index: u64, last_term: u64, max_encoded_bytes: u64) -> WitnessSuffixRequest {
        WitnessSuffixRequest {
            identity: WitnessSuffixIdentity {
                local_recovery: false,
                role: StateRole::Follower,
                region_id: 1,
                peer_id: 1,
                fetch_generation: Uuid::new_v4(),
                term: 7,
                epoch: RegionEpoch::default(),
                base_index: 5,
                preprocessed_index: 5,
                truncated_index: 5,
                truncated_term: if last_index == 5 { last_term } else { 6 },
                committed_index: 5,
                last_index,
                last_term,
            },
            max_entries: MAX_WITNESS_SUFFIX_ENTRIES,
            max_encoded_bytes,
        }
    }

    fn entry(index: u64, term: u64, data_len: usize) -> Entry {
        let mut entry = Entry::default();
        entry.index = index;
        entry.term = term;
        entry.data = vec![42; data_len].into();
        entry
    }

    #[test]
    fn test_async_suffix_requires_contiguous_complete_bounded_entries() {
        let dir = tempfile::tempdir().unwrap();
        let engine = RfEngine::open(dir.path(), &RfEngineConfig::default(), None, None).unwrap();
        let mut batch = WriteBatch::new();
        for index in 6..=8 {
            batch.append_raft_log(1, 1, 0, &entry(index, 7, 16));
        }
        engine.write(batch).unwrap();

        let WitnessSuffixFetch::Complete { evidence, .. } = request(8, 7, 1024).fetch(&engine)
        else {
            panic!("the complete suffix should fit");
        };
        assert_eq!(
            evidence
                .entries
                .iter()
                .map(|entry| entry.index)
                .collect::<Vec<_>>(),
            vec![6, 7, 8]
        );
        assert_eq!((evidence.base_index, evidence.base_term), (5, 6));
        assert_eq!(
            evidence.encoded_bytes,
            evidence
                .entries
                .iter()
                .map(|entry| entry.compute_size() as u64)
                .sum::<u64>()
        );
        assert!(matches!(
            request(8, 7, 20).fetch(&engine),
            WitnessSuffixFetch::Unknown(_)
        ));
        // Unlike Raft's fetch path, bounded evidence does not return an
        // oversized first entry.
        assert!(matches!(
            request(6, 7, 1).fetch(&engine),
            WitnessSuffixFetch::Unknown(_)
        ));
        let mut count_limited = request(8, 7, 1024);
        count_limited.max_entries = 2;
        assert!(matches!(
            count_limited.fetch(&engine),
            WitnessSuffixFetch::Unknown(_)
        ));
        assert!(matches!(
            request(8, 8, 1024).fetch(&engine),
            WitnessSuffixFetch::Unknown(_)
        ));
        assert!(matches!(
            request(9, 7, 1024).fetch(&engine),
            WitnessSuffixFetch::Unknown(_)
        ));
        assert_eq!(engine.get_last_index(1), Some(8));
    }

    #[test]
    fn test_async_suffix_rejects_gap_and_compacted_prefix() {
        let dir = tempfile::tempdir().unwrap();
        let engine = RfEngine::open(dir.path(), &RfEngineConfig::default(), None, None).unwrap();
        let mut batch = WriteBatch::new();
        batch.append_raft_log(1, 1, 0, &entry(6, 7, 16));
        batch.append_raft_log(1, 1, 0, &entry(8, 7, 16));
        engine.write(batch).unwrap();
        assert!(matches!(
            request(8, 7, 1024).fetch(&engine),
            WitnessSuffixFetch::Unknown(_)
        ));
        let mut compacted = request(8, 7, 1024);
        compacted.identity.truncated_index = 6;
        assert!(matches!(
            compacted.fetch(&engine),
            WitnessSuffixFetch::Unknown(_)
        ));
    }

    #[test]
    fn test_offloaded_suffix_is_unknown_when_byte_budget_ends_early() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = RfEngineConfig::default();
        cfg.target_file_size = ReadableSize(1024);
        cfg.rlog_soft_memory_limit = ReadableSize(1024);
        let engine = RfEngine::open(dir.path(), &cfg, None, None).unwrap();

        // Persist the witness suffix, then rotate enough WAL epochs for its
        // immutable rlog file to be published.
        let mut batch = WriteBatch::new();
        for index in 6..=8 {
            batch.append_raft_log(1, 1, 0, &entry(index, 7, 16));
        }
        engine.write(batch).unwrap();
        for index in 1..=5 {
            let mut batch = WriteBatch::new();
            batch.append_raft_log(2, 2, 0, &entry(index, 7, 2048));
            engine.write(batch).unwrap();
        }
        eventually(Duration::from_millis(50), Duration::from_secs(5), || {
            fs::read_dir(dir.path()).unwrap().any(|path| {
                path.unwrap()
                    .file_name()
                    .to_string_lossy()
                    .starts_with("0000000000000001_")
            })
        });

        // Restart so the suffix is fetched from rlog rather than in-memory
        // WAL state. A partial bounded read is never complete owner evidence.
        engine.stop_worker(false);
        drop(engine);
        let engine = RfEngine::open(dir.path(), &cfg, None, None).unwrap();
        assert!(matches!(
            request(8, 7, 1024).fetch(&engine),
            WitnessSuffixFetch::Complete { .. }
        ));
        assert!(matches!(
            request(8, 7, entry(6, 7, 16).compute_size() as u64).fetch(&engine),
            WitnessSuffixFetch::Unknown(_)
        ));
    }

    #[test]
    fn test_async_suffix_reply_bypasses_raft_callback() {
        let dir = tempfile::tempdir().unwrap();
        let engine = RfEngine::open(dir.path(), &RfEngineConfig::default(), None, None).unwrap();
        let (sender, receiver) = sync_channel(1);
        let mut runner = ReadRunner::new(engine, PanicNotifier);
        runner.run(ReadTask::WitnessSuffixEvidence {
            request: request(5, 7, 1024),
            completion: sender,
        });
        assert!(matches!(
            receiver.try_recv(),
            Ok(WitnessSuffixFetch::Complete { .. })
        ));
    }
}
