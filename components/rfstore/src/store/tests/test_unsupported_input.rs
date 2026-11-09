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
//! The slice covered here is the panic/rejection surface only. Prefix-boundary
//! and poisoning behaviour on the proposal, preprocess, apply and replay paths
//! needs the peer-level harness and is tracked separately.

use std::panic::{AssertUnwindSafe, catch_unwind};

use kvproto::raft_cmdpb::AdminCmdType;
use raftstore::store::util::admin_cmd_epoch_lookup;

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
