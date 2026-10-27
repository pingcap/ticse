// Copyright 2026 PingCAP, Inc.

//! Complete retained MANIFEST image bounds, independent of Raft log payloads.
//!
//! This tracks state keys and value lengths, including historical versions and
//! complete ShardMeta images copied into other peers. It does not interpret log
//! entries or establish an admission basis for work that has not produced a
//! WriteBatch yet.

use std::{
    collections::{BTreeMap, HashMap},
    convert::TryFrom,
};

use bytes::Bytes;

#[cfg(test)]
use crate::peers::RaftPeers;
use crate::{WriteBatch, disk_budget::BudgetError};

// changeset.proto uses single-byte tags for all these fields. A length prefix
// needs at most five bytes because the complete encoded image must fit u32.
// PeerState has two bytes fields (2 * 6) plus its repeated-message wrapper (6).
const STATE_OVERHEAD: u64 = 18;
// RaftLogFile has two uint64 fields (2 * 11), two uint32 fields (2 * 6), and
// its repeated-message wrapper (6), totaling at most 40 bytes.
const FILE_OVERHEAD: u64 = 96;
// PeerMeta has three uint64 fields (3 * 11), one uint32 field (6), and its
// repeated-message wrapper (6), totaling at most 45 bytes before states/files.
const PEER_OVERHEAD: u64 = 128;
// ChangeSet has two uint32 fields (2 * 6); the on-disk record adds eight bytes.
const IMAGE_OVERHEAD: u64 = 128;

#[derive(Clone, Debug, PartialEq, Eq)]
struct ProjectedPeer {
    states: BTreeMap<Bytes, u64>,
    file_count: u64,
    bound: u64,
}

impl ProjectedPeer {
    fn new(file_count: u64) -> Result<Self, BudgetError> {
        let bound = file_count
            .checked_mul(FILE_OVERHEAD)
            .and_then(|size| size.checked_add(PEER_OVERHEAD))
            .ok_or(BudgetError::Invalid("MANIFEST peer bound overflow"))?;
        Ok(Self {
            states: BTreeMap::new(),
            file_count,
            bound,
        })
    }

    fn set_state(&mut self, key: Bytes, value_len: u64) -> Result<(), BudgetError> {
        let next_bound = state_bound(&key, value_len)?;
        if let Some(previous_len) = self.states.remove(&key) {
            self.bound = self
                .bound
                .checked_sub(state_bound(&key, previous_len)?)
                .ok_or(BudgetError::Invalid("MANIFEST state bound underflow"))?;
        }
        // Empty WriteBatch values are deletion tombstones, not retained states.
        if value_len != 0 {
            self.bound = self
                .bound
                .checked_add(next_bound)
                .ok_or(BudgetError::Invalid("MANIFEST state bound overflow"))?;
            self.states.insert(key, value_len);
        }
        Ok(())
    }
}

/// A transaction contains only changed keys. Cloning a peer's complete
/// historical-state tree on every Ready would make admission grow with history.
struct PeerProjectionDelta {
    states: BTreeMap<Bytes, u64>,
    file_count: u64,
    bound: u64,
}

impl PeerProjectionDelta {
    fn new(previous: Option<&ProjectedPeer>) -> Self {
        Self {
            states: BTreeMap::new(),
            file_count: previous.map_or(0, |peer| peer.file_count),
            bound: previous.map_or(PEER_OVERHEAD, |peer| peer.bound),
        }
    }

    fn set_state(
        &mut self,
        previous: Option<&ProjectedPeer>,
        key: Bytes,
        value_len: u64,
    ) -> Result<(), BudgetError> {
        let next = state_bound(&key, value_len)?;
        let old = self
            .states
            .get(&key)
            .copied()
            .or_else(|| previous.and_then(|peer| peer.states.get(&key).copied()))
            .unwrap_or(0);
        if old != 0 {
            self.bound = self
                .bound
                .checked_sub(state_bound(&key, old)?)
                .ok_or(BudgetError::Invalid("MANIFEST delta bound underflow"))?;
        }
        if value_len != 0 {
            self.bound = self
                .bound
                .checked_add(next)
                .ok_or(BudgetError::Invalid("MANIFEST delta bound overflow"))?;
        }
        self.states.insert(key, value_len);
        Ok(())
    }

    fn add_files(&mut self, increase: u64) -> Result<(), BudgetError> {
        self.file_count = self
            .file_count
            .checked_add(increase)
            .ok_or(BudgetError::Invalid("MANIFEST file count overflow"))?;
        self.bound = increase
            .checked_mul(FILE_OVERHEAD)
            .and_then(|bytes| self.bound.checked_add(bytes))
            .ok_or(BudgetError::Invalid("MANIFEST file bound overflow"))?;
        Ok(())
    }
}

/// A conservative complete-image bound for future MANIFEST rewrites.
///
/// The manager must serialize this projection with the matching engine apply
/// and ledger update. Keys retain their shared Bytes allocation; values are
/// represented only by lengths. Peer wrappers survive truncation and deletion
/// of every state, because MANIFEST may retain a tombstoned peer.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct MetadataProjection {
    peers: HashMap<u64, ProjectedPeer>,
    image_bound: u64,
}

impl MetadataProjection {
    /// Initializes from all peers, their complete retained state maps, and
    /// their retained rlog file counts. Include peer 0 and historical keys.
    /// Empty values have the same deletion semantics as a WriteBatch.
    pub(crate) fn from_snapshot<I, S>(snapshot: I) -> Result<Self, BudgetError>
    where
        I: IntoIterator<Item = (u64, S, u64)>,
        S: IntoIterator<Item = (Bytes, u64)>,
    {
        let mut projection = Self {
            peers: HashMap::new(),
            image_bound: IMAGE_OVERHEAD,
        };
        for (peer_id, states, file_count) in snapshot {
            let mut peer = ProjectedPeer::new(file_count)?;
            for (key, value_len) in states {
                peer.set_state(key, value_len)?;
            }
            projection.insert_snapshot_peer(peer_id, peer)?;
        }
        Ok(projection)
    }

    /// Captures all states and actual retained file counts during engine
    /// bootstrap, before writers or compaction can change this basis. This
    /// deliberately includes tombstoned peers and file-only peers.
    #[cfg(test)]
    pub(crate) fn from_peers(raft_peers: &RaftPeers) -> Result<Self, BudgetError> {
        let mut projection =
            Self::from_snapshot(std::iter::empty::<(u64, std::iter::Empty<(Bytes, u64)>, u64)>())?;
        let files = raft_peers.peer_rlog_files.load();
        let peers = raft_peers.peers.pin();
        for (&peer_id, data) in peers.iter() {
            let data = data.read().unwrap();
            let file_count = files.get(&peer_id).map_or(0, |files| files.len());
            let mut peer = ProjectedPeer::new(checked_len(file_count)?)?;
            for (key, value) in &data.meta.states {
                peer.set_state(key.clone(), checked_len(value.len())?)?;
            }
            projection.insert_snapshot_peer(peer_id, peer)?;
        }
        for (&peer_id, files) in files.iter() {
            if !projection.peers.contains_key(&peer_id) {
                let peer = ProjectedPeer::new(checked_len(files.len())?)?;
                projection.insert_snapshot_peer(peer_id, peer)?;
            }
        }
        Ok(projection)
    }

    /// Includes the complete protobuf image and its on-disk record framing.
    pub(crate) fn image_bound(&self) -> u64 {
        self.image_bound
    }

    /// Projects actual state replacements and prepays their complete-image
    /// growth before publishing the projection.
    ///
    /// `future_file_count_increases` contains additional retained rlog file
    /// counts, supplied by the backend's independent uncompressed file bound;
    /// entries for the same peer accumulate. No file-count decrease or escrow
    /// refund is implied by truncation or state deletion.
    ///
    /// `fund(previous, next, increase)` must perform only atomic ledger
    /// accounting, with no IO, and leave that ledger unchanged on error. Its
    /// increase is `next.saturating_sub(previous)`; a decrease never authorizes
    /// a refund. On any error, all state lengths, file counts and image size
    /// remain unchanged. Only changed keys are staged; historical peer indexes
    /// are not cloned.
    pub(crate) fn project_and_fund<T, I, F>(
        &mut self,
        wb: &WriteBatch,
        future_file_count_increases: I,
        fund: F,
    ) -> Result<T, BudgetError>
    where
        I: IntoIterator<Item = (u64, u64)>,
        F: FnOnce(u64, u64, u64) -> Result<T, BudgetError>,
    {
        self.project_lengths_and_fund(
            wb.peers.iter().map(|(&peer_id, batch)| {
                (
                    peer_id,
                    batch
                        .states
                        .iter()
                        .map(|(key, value)| (key.clone(), value.len() as u64)),
                )
            }),
            future_file_count_increases,
            fund,
        )
    }

    /// Projects already decoded recovery state lengths without retaining log
    /// payloads or full historical ShardMeta values in a second WriteBatch.
    pub(crate) fn project_lengths_and_fund<T, U, S, I, F>(
        &mut self,
        updates: U,
        future_file_count_increases: I,
        fund: F,
    ) -> Result<T, BudgetError>
    where
        U: IntoIterator<Item = (u64, S)>,
        S: IntoIterator<Item = (Bytes, u64)>,
        I: IntoIterator<Item = (u64, u64)>,
        F: FnOnce(u64, u64, u64) -> Result<T, BudgetError>,
    {
        let mut projected = HashMap::new();
        for (peer_id, states) in updates {
            let previous = self.peers.get(&peer_id);
            let peer = projected
                .entry(peer_id)
                .or_insert_with(|| PeerProjectionDelta::new(previous));
            for (key, value_len) in states {
                peer.set_state(previous, key, value_len)?;
            }
        }
        for (peer_id, increase) in future_file_count_increases {
            let peer = projected
                .entry(peer_id)
                .or_insert_with(|| PeerProjectionDelta::new(self.peers.get(&peer_id)));
            peer.add_files(increase)?;
        }

        let mut next = self.image_bound;
        for (peer_id, peer) in &projected {
            let previous = self.peers.get(peer_id).map_or(0, |peer| peer.bound);
            next = next
                .checked_sub(previous)
                .and_then(|size| size.checked_add(peer.bound))
                .ok_or(BudgetError::Invalid("MANIFEST image bound overflow"))?;
        }
        validate_image_bound(next)?;
        let funded = fund(
            self.image_bound,
            next,
            next.saturating_sub(self.image_bound),
        )?;
        for (peer_id, delta) in projected {
            let peer = self.peers.entry(peer_id).or_insert_with(|| ProjectedPeer {
                states: BTreeMap::new(),
                file_count: 0,
                bound: 0,
            });
            peer.file_count = delta.file_count;
            peer.bound = delta.bound;
            for (key, value_len) in delta.states {
                if value_len == 0 {
                    peer.states.remove(&key);
                } else {
                    peer.states.insert(key, value_len);
                }
            }
        }
        self.image_bound = next;
        Ok(funded)
    }

    fn insert_snapshot_peer(
        &mut self,
        peer_id: u64,
        peer: ProjectedPeer,
    ) -> Result<(), BudgetError> {
        if self.peers.contains_key(&peer_id) {
            return Err(BudgetError::Invalid("duplicate MANIFEST snapshot peer"));
        }
        let next = self
            .image_bound
            .checked_add(peer.bound)
            .ok_or(BudgetError::Invalid("MANIFEST image bound overflow"))?;
        validate_image_bound(next)?;
        self.peers.insert(peer_id, peer);
        self.image_bound = next;
        Ok(())
    }
}

fn checked_len(len: usize) -> Result<u64, BudgetError> {
    u64::try_from(len).map_err(|_| BudgetError::Invalid("MANIFEST length overflow"))
}

fn state_bound(key: &[u8], value_len: u64) -> Result<u64, BudgetError> {
    if key.len() > usize::from(u16::MAX) {
        return Err(BudgetError::Invalid(
            "MANIFEST state key exceeds WAL encoding",
        ));
    }
    if value_len > u64::from(u32::MAX) {
        return Err(BudgetError::Invalid(
            "MANIFEST state value exceeds WAL encoding",
        ));
    }
    checked_len(key.len())?
        .checked_add(value_len)
        .and_then(|size| size.checked_add(STATE_OVERHEAD))
        .ok_or(BudgetError::Invalid("MANIFEST state bound overflow"))
}

fn validate_image_bound(bound: u64) -> Result<(), BudgetError> {
    // rust-protobuf's generated compute_size accumulates into u32, including
    // nested messages. Reject before an oversized image can wrap that counter.
    if bound > u64::from(u32::MAX) {
        return Err(BudgetError::Invalid(
            "MANIFEST image exceeds protobuf encoding",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::{
        collections::VecDeque,
        sync::{Arc, RwLock},
    };

    use arc_swap::ArcSwap;
    use protobuf::Message;
    use raft_proto::eraftpb::Entry;

    use super::*;
    use crate::{TRUNCATE_ALL_INDEX, engine::PeerData, manifest::PeerFile};

    fn state(key: &'static [u8], value_len: u64) -> (Bytes, u64) {
        (Bytes::from_static(key), value_len)
    }

    #[test]
    fn test_complete_image_bound_covers_protobuf_wrappers() {
        let states = vec![
            (Bytes::from(vec![b'k'; usize::from(u16::MAX)]), 128 * 1024),
            state(b"raft-state-v1", 64),
            state(b"region-state-v1", 256),
            state(b"region-state-v2", 512),
        ];
        let projection = MetadataProjection::from_snapshot(vec![
            (u64::MAX, states.clone(), 3),
            (0, vec![state(b"store-control", 1024)], 0),
            (7, vec![], 0),
        ])
        .unwrap();
        let mut change_set = rfenginepb::ChangeSet::new();
        change_set.set_epoch_id(u32::MAX);
        change_set.set_delayed_epoches(u32::MAX);
        for (&peer_id, peer) in &projection.peers {
            let mut meta = rfenginepb::PeerMeta::new();
            meta.set_peer_id(peer_id);
            meta.set_region_id(u64::MAX);
            meta.set_truncated_index(TRUNCATE_ALL_INDEX);
            meta.set_keyspace_id(u32::MAX);
            for (key, &value_len) in &peer.states {
                let mut state = rfenginepb::PeerState::new();
                state.set_key(key.to_vec());
                state.set_value(vec![1; usize::try_from(value_len).unwrap()]);
                meta.mut_states().push(state);
            }
            for _ in 0..peer.file_count {
                let mut file = rfenginepb::RaftLogFile::new();
                file.set_first_index(u64::MAX);
                file.set_last_index(u64::MAX);
                file.set_last_term(u32::MAX);
                file.set_epoch_id(u32::MAX);
                meta.mut_files().push(file);
            }
            change_set.mut_peers().push(meta);
        }
        assert!(projection.image_bound() >= u64::from(change_set.compute_size()) + 8);
        assert_eq!(projection.peers[&u64::MAX].states.len(), states.len());
        assert!(projection.peers.contains_key(&7));
    }

    #[test]
    fn test_state_replacement_preserves_history_and_shared_keys() {
        let key = Bytes::from(vec![b'm'; 64]);
        let key_ptr = key.as_ptr();
        let mut projection = MetadataProjection::from_snapshot(vec![(
            5,
            vec![(key.clone(), 4096), state(b"region-v1", 512)],
            2,
        )])
        .unwrap();
        let previous = projection.image_bound();
        let mut wb = WriteBatch::new();
        wb.set_state_bytes(5, 1, 0, key.clone(), Bytes::from(vec![1; 8192]));
        wb.set_state(5, 1, 0, b"region-v2", &[2; 1024]);
        let expected_growth = 4096 + state_bound(b"region-v2", 1024).unwrap();
        let funded = projection
            .project_and_fund(&wb, [], |before, after, growth| {
                assert_eq!(before, previous);
                assert_eq!(after, previous + expected_growth);
                assert_eq!(growth, expected_growth);
                Ok(17)
            })
            .unwrap();
        assert_eq!(funded, 17);
        assert_eq!(projection.peers[&5].states.len(), 3);
        assert_eq!(projection.peers[&5].states[&key], 8192);
        assert_eq!(projection.peers[&5].states[b"region-v1".as_slice()], 512);
        assert_eq!(
            projection.peers[&5]
                .states
                .get_key_value(&key)
                .unwrap()
                .0
                .as_ptr(),
            key_ptr
        );
    }

    #[test]
    fn test_split_children_charge_each_complete_metadata_image() {
        let metadata = Bytes::from(vec![3; 128 * 1024]);
        let key = Bytes::from_static(b"shard-meta");
        let mut projection = MetadataProjection::from_snapshot(vec![(
            5,
            vec![(key.clone(), checked_len(metadata.len()).unwrap())],
            1,
        )])
        .unwrap();
        let previous = projection.image_bound();
        let mut wb = WriteBatch::new();
        for peer_id in [5, 6, 7] {
            wb.set_state_bytes(peer_id, peer_id, 0, key.clone(), metadata.clone());
            wb.set_state(peer_id, peer_id, 0, b"raft-v2", &[4; 64]);
        }
        wb.set_state(0, 0, 0, b"gc-fence", &[5; 128]);
        let child = PEER_OVERHEAD
            + state_bound(&key, checked_len(metadata.len()).unwrap()).unwrap()
            + state_bound(b"raft-v2", 64).unwrap();
        let expected_growth = 2 * child
            + state_bound(b"raft-v2", 64).unwrap()
            + PEER_OVERHEAD
            + state_bound(b"gc-fence", 128).unwrap();
        projection
            .project_and_fund(&wb, [], |before, after, growth| {
                assert_eq!(before, previous);
                assert_eq!(growth, expected_growth);
                assert_eq!(after, before + growth);
                Ok(())
            })
            .unwrap();
        for peer_id in [5, 6, 7] {
            assert_eq!(projection.peers[&peer_id].states[&key], 128 * 1024);
        }
        assert!(projection.peers.contains_key(&0));
    }

    #[test]
    fn test_historical_state_cleanup_retains_peer_and_file_escrow() {
        let mut projection = MetadataProjection::from_snapshot(vec![(
            7,
            vec![state(b"region-v1", 512), state(b"region-v2", 1024)],
            3,
        )])
        .unwrap();
        let mut wb = WriteBatch::new();
        wb.set_state(7, 1, 0, b"region-v1", b"");
        wb.set_state(7, 1, 0, b"region-v2", b"");
        wb.set_state(7, 1, 0, b"unknown-key", b"");
        wb.truncate_raft_log(7, 1, 0, TRUNCATE_ALL_INDEX);
        projection
            .project_and_fund(&wb, [], |previous, next, growth| {
                assert!(next < previous);
                assert_eq!(growth, 0);
                Ok(())
            })
            .unwrap();
        assert_eq!(
            projection.image_bound(),
            IMAGE_OVERHEAD + PEER_OVERHEAD + 3 * FILE_OVERHEAD
        );
        assert!(projection.peers[&7].states.is_empty());
        assert_eq!(projection.peers[&7].file_count, 3);
    }

    #[test]
    fn test_opaque_log_payload_does_not_substitute_for_metadata() {
        let mut projection =
            MetadataProjection::from_snapshot(vec![(5, vec![state(b"shard-meta", 128 * 1024)], 1)])
                .unwrap();
        let previous = projection.image_bound();
        let mut entry = Entry::new();
        entry.set_index(1);
        entry.set_term(1);
        entry.set_data(vec![7; 256 * 1024].into());
        let mut wb = WriteBatch::new();
        wb.append_raft_log(5, 1, 0, &entry);
        projection
            .project_and_fund(&wb, [], |before, after, growth| {
                assert_eq!(before, previous);
                assert_eq!(after, previous);
                assert_eq!(growth, 0);
                Ok(())
            })
            .unwrap();
        projection
            .project_and_fund(&wb, [(5, 2), (5, 3)], |_, _, growth| {
                assert_eq!(growth, 5 * FILE_OVERHEAD);
                Ok(())
            })
            .unwrap();
        assert_eq!(projection.peers[&5].file_count, 6);
        assert_eq!(
            projection.peers[&5].states[b"shard-meta".as_slice()],
            128 * 1024
        );
    }

    #[test]
    fn test_failed_funding_rolls_back_states_files_and_image() {
        let snapshot = || vec![(5, vec![state(b"meta", 1024)], 2)];
        let mut projection = MetadataProjection::from_snapshot(snapshot()).unwrap();
        let unchanged = MetadataProjection::from_snapshot(snapshot()).unwrap();
        let mut wb = WriteBatch::new();
        wb.set_state(5, 1, 0, b"meta", &[1; 2048]);
        wb.set_state(6, 2, 0, b"meta", &[2; 1024]);
        let increases = [(5, 3), (6, 2), (7, 4)];
        let failed = projection.project_and_fund(&wb, increases, |_, _, _| {
            Err::<(), _>(BudgetError::Exhausted(1))
        });
        assert_eq!(failed, Err(BudgetError::Exhausted(1)));
        assert_eq!(projection, unchanged);
        projection
            .project_and_fund(&wb, increases, |_, _, _| Ok(()))
            .unwrap();
        assert_eq!(projection.peers[&5].states[b"meta".as_slice()], 2048);
        assert_eq!(projection.peers[&5].file_count, 5);
        assert_eq!(projection.peers[&6].file_count, 2);
        assert_eq!(projection.peers[&7].file_count, 4);
    }

    #[test]
    fn test_encoding_limits_and_file_overflow_reject_before_funding() {
        for (key, value_len, expected_error) in [
            (
                Bytes::from(vec![1; usize::from(u16::MAX) + 1]),
                1,
                "MANIFEST state key exceeds WAL encoding",
            ),
            (
                Bytes::from_static(b"meta"),
                u64::from(u32::MAX) + 1,
                "MANIFEST state value exceeds WAL encoding",
            ),
            (
                Bytes::from_static(b"meta"),
                u64::from(u32::MAX),
                "MANIFEST image exceeds protobuf encoding",
            ),
        ] {
            let error = MetadataProjection::from_snapshot([(5, [(key, value_len)], 0)])
                .expect_err("unencodable state must be rejected");
            assert_eq!(error, BudgetError::Invalid(expected_error));
        }
        for (file_count, expected_error) in [
            (
                u64::from(u32::MAX) / FILE_OVERHEAD,
                "MANIFEST image exceeds protobuf encoding",
            ),
            (u64::MAX, "MANIFEST peer bound overflow"),
        ] {
            let error =
                MetadataProjection::from_snapshot([(5, Vec::<(Bytes, u64)>::new(), file_count)])
                    .expect_err("unencodable file count must be rejected");
            assert_eq!(error, BudgetError::Invalid(expected_error));
        }

        let snapshot = || vec![(5, vec![state(b"meta", 64)], 1)];
        let mut projection = MetadataProjection::from_snapshot(snapshot()).unwrap();
        let unchanged = MetadataProjection::from_snapshot(snapshot()).unwrap();
        let mut wb = WriteBatch::new();
        wb.set_state(5, 1, 0, b"meta", &[1; 128]);
        let rejected: Result<(), BudgetError> =
            projection.project_and_fund(&wb, [(5, u64::MAX)], |_, _, _| {
                panic!("overflow must be rejected before funding")
            });
        assert_eq!(
            rejected.expect_err("file overflow must be rejected"),
            BudgetError::Invalid("MANIFEST file count overflow")
        );
        assert_eq!(projection, unchanged);

        wb.set_state_bytes(
            6,
            2,
            0,
            Bytes::from(vec![1; usize::from(u16::MAX) + 1]),
            Bytes::from_static(b"value"),
        );
        let rejected: Result<(), BudgetError> = projection.project_and_fund(&wb, [], |_, _, _| {
            panic!("encoding failure must be rejected before funding")
        });
        assert_eq!(
            rejected.expect_err("unencodable state must be rejected"),
            BudgetError::Invalid("MANIFEST state key exceeds WAL encoding")
        );
        assert_eq!(projection, unchanged);
    }

    #[test]
    fn test_bootstrap_includes_store_history_tombstone_and_file_only_peer() {
        let files = HashMap::from([
            (5, VecDeque::from([PeerFile::new(1, 1, 2, 1)])),
            (7, VecDeque::from([PeerFile::new(1, 3, 4, 1)])),
        ]);
        let raft_peers = RaftPeers::new("unused".into(), Arc::new(ArcSwap::from_pointee(files)));
        let mut store = PeerData::new(0, 0, 0);
        store.meta.set_state(b"store-control", b"control");
        let mut tombstone = PeerData::new(5, 1, 0);
        tombstone.meta.set_state(b"region-v1", b"previous");
        tombstone.meta.set_state(b"region-v2", b"current");
        tombstone.meta.truncated_idx = TRUNCATE_ALL_INDEX;
        let peers = raft_peers.peers.pin();
        peers.insert(0, RwLock::new(store));
        peers.insert(5, RwLock::new(tombstone));
        let projection = MetadataProjection::from_peers(&raft_peers).unwrap();
        assert_eq!(projection.peers.len(), 3);
        assert_eq!(projection.peers[&0].states[b"store-control".as_slice()], 7);
        assert_eq!(projection.peers[&5].states.len(), 2);
        assert_eq!(projection.peers[&5].file_count, 1);
        assert!(projection.peers[&7].states.is_empty());
        assert_eq!(projection.peers[&7].file_count, 1);
    }
}
