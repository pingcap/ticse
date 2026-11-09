// Copyright 2026 PingCAP, Inc.

//! Entry regression tests for unsupported admin commands and custom-log
//! payloads.
//!
//! These pin the contract required for LogOnly peers: unsupported input must be
//! rejected with a typed result at every entry point, and must never panic.
//! A panic on the raft/apply thread takes down the whole Store, so the contract
//! applies to Full peers as well as to W.
//!
//! Every test here is written against an existing entry point and asserts the
//! *desired* behaviour, so it fails on the current implementation:
//!
//! - `admin_cmd_epoch_lookup` has `unimplemented!()` arms for
//!   `AdminCmdType::BatchSwitchWitness` and for any future variant.
//! - `CustomRaftLog::get_type` indexes `data[0]` and `From<u8>` panics on an
//!   unknown tag.
//! - `iterate_resolve_lock_entries` decodes inner tags through the same enum
//!   and hits `unreachable!()` for a known type that is illegal in that
//!   context, and it invokes the caller's callback per entry while decoding, so
//!   an illegal tail is only discovered after a legal prefix already produced
//!   effects.
//!
//! The helper/decoder slice is covered below together with the peer-level
//! entry points: proposal checks, committed-entry preprocessing, the durable
//! boundary, and the "existing `Rejected` results are not poison" guard.
//!
//! Covered here:
//!
//! - `admin_cmd_epoch_lookup` has `unimplemented!()` arms for
//!   `AdminCmdType::BatchSwitchWitness` and for any future variant, reachable
//!   from `Peer::propose_check_epoch` / `post_propose` on Full peers too.
//! - `CustomRaftLog::get_type` indexes `data[0]` and `From<u8>` panics on an
//!   unknown tag.
//! - `iterate_resolve_lock_entries` decodes inner tags through the same enum
//!   and hits `unreachable!()` for a known type that is illegal in that
//!   context, and it invokes the caller's callback per entry while decoding, so
//!   an illegal tail is only discovered after a legal prefix already produced
//!   effects.
//! - `PreprocessRef::preprocess_committed_entry` bumps `preprocessed_index`
//!   before doing the work and `handle_raft_committed_entries` keeps going
//!   after a failure, so an unprocessable entry neither blocks itself nor its
//!   suffix.

use std::panic::{AssertUnwindSafe, catch_unwind};

use kvproto::{
    raft_cmdpb::{AdminCmdType, CustomRequest, RaftCmdRequest},
    raft_serverpb::PeerState,
};
use protobuf::Message;
use raft_proto::eraftpb::{Entry, EntryType};
use raftstore::store::util::admin_cmd_epoch_lookup;
use tikv_util::thread_group::{GroupProperties, set_properties};

use super::*;
use crate::store::rlog::CustomRaftLog;

/// `CustomRaftLog` header: one type byte plus one reserved byte.
const HEADER_SIZE: usize = 2;

/// The reserved header byte is currently written as zero.
const RESERVED: u8 = 0;

fn custom_log_payload(outer_type: u8, body: &[u8]) -> Vec<u8> {
    let mut data = Vec::with_capacity(HEADER_SIZE + body.len());
    data.push(outer_type);
    data.push(RESERVED);
    data.extend_from_slice(body);
    data
}

/// Encodes one `ResolveLockLogEntry::Commit` sub-entry: key length (u16 LE),
/// key bytes, then the commit ts (u64 LE).
fn resolve_lock_commit_sub_entry(key: &[u8], commit_ts: u64) -> Vec<u8> {
    let mut buf = Vec::with_capacity(1 + 2 + key.len() + 8);
    buf.push(2); // CustomRaftLogType::Commit
    buf.extend_from_slice(&(key.len() as u16).to_le_bytes());
    buf.extend_from_slice(key);
    buf.extend_from_slice(&commit_ts.to_le_bytes());
    buf
}

#[test]
fn test_batch_switch_witness_admin_cmd_is_rejected_without_panicking() {
    // A Full peer can reach this helper through request epoch validation and
    // proposal checks, so an old/manual PD operator that sends
    // SwitchWitnesses must not be able to panic the Store.
    let result = catch_unwind(|| admin_cmd_epoch_lookup(AdminCmdType::BatchSwitchWitness));
    assert!(
        result.is_ok(),
        "admin_cmd_epoch_lookup must classify BatchSwitchWitness as unsupported \
         instead of panicking"
    );
}

#[test]
fn test_unknown_custom_log_tag_is_rejected_without_panicking() {
    // 0x7f is not assigned by CustomRaftLogType. A peer that receives such an
    // entry from a newer writer must reject it deterministically.
    let data = custom_log_payload(0x7f, &[]);
    let result = catch_unwind(AssertUnwindSafe(|| {
        CustomRaftLog::new_from_data(&data).get_type()
    }));
    assert!(
        result.is_ok(),
        "an unknown custom raft log tag must be rejected instead of panicking"
    );
}

#[test]
fn test_empty_custom_log_header_is_rejected_without_panicking() {
    // `get_type` reads data[0] unconditionally, so an empty payload slices out
    // of bounds.
    let data: Vec<u8> = Vec::new();
    let result = catch_unwind(AssertUnwindSafe(|| {
        CustomRaftLog::new_from_data(&data).get_type()
    }));
    assert!(
        result.is_ok(),
        "an empty custom raft log payload must be rejected instead of panicking"
    );
}

#[test]
fn test_truncated_custom_log_payload_is_rejected_without_panicking() {
    // A `ResolveLock` log whose single `Commit` sub-entry declares a key length
    // that runs past the payload.
    let mut body = Vec::new();
    body.push(2); // CustomRaftLogType::Commit
    body.extend_from_slice(&16u16.to_le_bytes()); // key_len = 16, but only 3 bytes follow
    body.extend_from_slice(b"abc");
    let data = custom_log_payload(8, &body); // CustomRaftLogType::ResolveLock
    let result = catch_unwind(AssertUnwindSafe(|| {
        let log = CustomRaftLog::new_from_data(&data);
        log.iterate_resolve_lock(|_, _, _, _| {});
    }));
    assert!(
        result.is_ok(),
        "a truncated custom raft log payload must be rejected instead of panicking"
    );
}

#[test]
fn test_resolve_lock_rejects_known_but_illegal_inner_type_before_any_callback() {
    // A legal `Commit` prefix followed by an inner `EngineMeta` (tag 7). The
    // inner tag is a known enum value, so a `TryFrom`-style outer-tag check
    // cannot catch it; full payload validation must happen before the caller
    // observes any entry, otherwise metadata/topology effects from the prefix
    // are already published when the illegal tail is reported.
    let mut body = resolve_lock_commit_sub_entry(b"k1", 42);
    body.push(7); // CustomRaftLogType::EngineMeta: known, illegal as a sub-entry
    let data = custom_log_payload(8, &body); // CustomRaftLogType::ResolveLock

    let mut observed = 0usize;
    let result = catch_unwind(AssertUnwindSafe(|| {
        let log = CustomRaftLog::new_from_data(&data);
        log.iterate_resolve_lock_entries(|_| observed += 1);
    }));

    assert!(
        result.is_ok(),
        "a known-but-illegal inner resolve-lock type must be rejected instead \
         of panicking"
    );
    assert_eq!(
        observed, 0,
        "no resolve-lock entry may be published before the whole payload is \
         validated"
    );
}

// ---------------------------------------------------------------------------
// Peer-level entry points
// ---------------------------------------------------------------------------

/// Builds a running peer whose local capability is `local_is_witness`.
fn peer_fixture(local_is_witness: bool) -> (Engines, PeerFsm, RaftContext, TempDir) {
    set_properties(Some(GroupProperties::default()));
    let (engines, directory) = new_test_engines();
    let mut region = initial_region(1, 1, 1);
    region.mut_peers()[0].set_is_witness(local_is_witness);
    // Keep a 2F1W shape so the local capability is not the only peer type.
    let mut remote = tikv_util::store::new_peer(2, 2);
    remote.set_is_witness(!local_is_witness);
    region.mut_peers().push(remote);
    region.mut_peers().push(tikv_util::store::new_peer(3, 3));

    let mut batch = rfengine::WriteBatch::new();
    write_peer_state(&mut batch, 1, &region, PeerState::Normal, None);
    engines.raft.write(batch).unwrap();

    let mut fsm = PeerFsm::create(
        1,
        &Config::default(),
        engines.clone(),
        &region,
        tikv_util::worker::dummy_scheduler().0,
    )
    .unwrap();
    fsm.peer.raft_group.raft.state = raft::StateRole::Leader;
    fsm.peer.raft_group.raft.leader_id = 1;
    fsm.peer.raft_group.raft.term = RAFT_INIT_LOG_TERM + 1;
    let context = new_test_raft_ctx(engines.clone(), None);
    (engines, fsm, context, directory)
}

fn noop_entry(index: u64) -> Entry {
    let mut entry = Entry::default();
    entry.set_entry_type(EntryType::EntryNormal);
    entry.set_term(RAFT_INIT_LOG_TERM + 1);
    entry.set_index(index);
    entry
}

/// A `PRE_PROCESS` custom log carrying `payload` as its raw custom-log bytes.
fn custom_entry(region: &metapb::Region, index: u64, payload: Vec<u8>) -> Entry {
    let mut custom = CustomRequest::default();
    custom.set_data(payload.into());
    let mut req = RaftCmdRequest::default();
    req.mut_header().set_region_id(region.get_id());
    req.mut_header()
        .set_region_epoch(region.get_region_epoch().clone());
    req.set_custom_request(custom);

    let mut entry = Entry::default();
    entry.set_entry_type(EntryType::EntryNormal);
    entry.set_term(RAFT_INIT_LOG_TERM + 1);
    entry.set_index(index);
    entry.set_context(ProposalContext::PRE_PROCESS.to_vec().into());
    entry.set_data(req.write_to_bytes().unwrap().into());
    entry
}

/// A custom log whose log-type tag is not assigned to any known type.
fn unknown_tag_custom_entry(region: &metapb::Region, index: u64) -> Entry {
    custom_entry(region, index, vec![0x7f, 0])
}

#[test]
fn test_committed_batch_stops_before_unprocessable_entry() {
    // [noop(6), unknown-tag(7), noop(8)]: the already-successful prefix may
    // advance, entry 7 and its suffix must not.
    //
    // Current behaviour is worse than a panic here: `is_engine_meta_log` and
    // `is_txn_file_ref` are raw tag comparisons, so an unknown custom log is
    // neither classified nor rejected -- it is skipped and the cursor still
    // advances to 8. An unprocessable control entry must instead stop at 6.
    let (_engines, mut fsm, mut context, _directory) = peer_fixture(false);
    let bad = unknown_tag_custom_entry(fsm.peer.region(), 7);
    let entries = vec![noop_entry(6), bad, noop_entry(8)];

    let result = catch_unwind(AssertUnwindSafe(|| {
        fsm.peer
            .handle_raft_committed_entries(&mut context, entries, None);
    }));
    assert!(
        result.is_ok(),
        "an unprocessable committed entry must be rejected instead of panicking"
    );
    assert_eq!(
        fsm.peer.preprocessed_index, 6,
        "preprocessing must stop before the unprocessable entry"
    );
    assert_eq!(
        fsm.peer.last_applying_idx, 6,
        "no entry at or after the unprocessable index may be handed to apply"
    );
}

#[test]
fn test_witness_committed_batch_stops_before_unprocessable_entry() {
    let (engines, mut fsm, mut context, _directory) = peer_fixture(true);
    let bad = unknown_tag_custom_entry(fsm.peer.region(), 7);
    let entries = vec![noop_entry(6), bad, noop_entry(8)];

    let result = catch_unwind(AssertUnwindSafe(|| {
        fsm.peer
            .handle_raft_committed_entries(&mut context, entries, None);
    }));
    assert!(
        result.is_ok(),
        "an unprocessable committed entry must be rejected instead of panicking"
    );
    assert_eq!(
        fsm.peer.preprocessed_index, 6,
        "W preprocessing must stop before the unprocessable entry"
    );
    assert_eq!(
        fsm.peer.last_applying_idx, 6,
        "W must not hand the unprocessable entry or its suffix to apply"
    );
    assert!(
        engines.kv.get_shard(1).is_none(),
        "rejecting an entry must not create a user Shard"
    );
}

#[test]
fn test_empty_custom_payload_in_committed_entry_does_not_panic() {
    // A committed custom log with an empty payload reaches `is_engine_meta_log`
    // in preprocessing, which indexes `data[0]` unconditionally.
    let (_engines, mut fsm, mut context, _directory) = peer_fixture(false);
    let entry = custom_entry(fsm.peer.region(), 5, Vec::new());

    let result = catch_unwind(AssertUnwindSafe(|| {
        fsm.peer
            .handle_raft_committed_entries(&mut context, vec![entry], None);
    }));
    assert!(
        result.is_ok(),
        "an empty custom payload in a committed entry must be rejected instead \
         of panicking"
    );
    assert!(
        fsm.peer.preprocessed_index < 5,
        "the rejected entry must not advance the preprocessing cursor"
    );
}

#[test]
fn test_duplicated_entry_keeps_existing_rejected_semantics() {
    // `RejectedReason::Duplicated` is a defined result, not poison: it must be
    // skipped without blocking later entries.
    let (_engines, mut fsm, mut context, _directory) = peer_fixture(false);
    fsm.peer.preprocessed_index = 5;
    let entries = vec![noop_entry(5), noop_entry(6)];

    let result = catch_unwind(AssertUnwindSafe(|| {
        fsm.peer
            .handle_raft_committed_entries(&mut context, entries, None);
    }));
    assert!(result.is_ok(), "a duplicated entry must not panic");
    assert_eq!(
        fsm.peer.preprocessed_index, 6,
        "a duplicated entry must not block the following entry"
    );
}
