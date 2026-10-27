// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Copyright 2026 PingCAP, Inc.

use api_version::ApiV2;
use kvproto::metapb::Region;
use txn_types::Key;

use super::{RecoveryScope, visit};
use crate::store::rlog::{CustomBuilder, CustomRaftLog, CustomRaftLogType, ResolveLockLogEntry};

pub(crate) fn region(keyspace: u32) -> Region {
    let prefix = (0x7800_0000 | keyspace).to_be_bytes();
    let upper = (u32::from_be_bytes(prefix) + 1).to_be_bytes();
    let mut region = crate::store::initial_region(1, 1, 1);
    region.set_start_key(Key::from_raw(&prefix).into_encoded());
    region.set_end_key(Key::from_raw(&upper).into_encoded());
    region
}

pub(crate) fn index_key(keyspace: u32, groups: usize, id: u64) -> Vec<u8> {
    // API v2 + t/table/_i/index + bytes datum (a non-NULL unique VARBINARY).
    let mut key = ApiV2::get_txn_keyspace_prefix(keyspace);
    key.push(b't');
    key.extend_from_slice(&(1u64 ^ (1 << 63)).to_be_bytes());
    key.extend_from_slice(b"_i");
    key.extend_from_slice(&(id ^ (1 << 63)).to_be_bytes());
    key.push(1);
    for _ in 1..groups {
        key.extend_from_slice(b"aaaaaaaa\xff");
    }
    key.extend_from_slice(&[0, 0, 0, 0, 0, 0, 0, 0, 247]);
    assert_eq!(key.len(), 24 + 9 * groups);
    key
}

pub(crate) fn row_key(id: u64) -> Vec<u8> {
    let mut key = b"x\0\0\x01t".to_vec();
    key.extend_from_slice(&(1u64 ^ (1 << 63)).to_be_bytes());
    key.extend_from_slice(b"_r");
    key.extend_from_slice(&(id ^ (1 << 63)).to_be_bytes());
    key
}

fn batch(key: &[u8], delete: bool, duplicates: usize) -> CustomBuilder {
    let mut builder = CustomBuilder::new();
    builder.set_type(CustomRaftLogType::ResolveLock);
    builder.append_type(CustomRaftLogType::Rollback);
    builder.append_rollback(key, 12345678900, delete);
    for _ in 0..duplicates {
        builder.append_rollback(key, 12345678900, false);
    }
    builder
}

fn collect(bytes: &[u8], scope: Option<RecoveryScope>) -> (usize, Vec<ResolveLockLogEntry<'_>>) {
    let mut entries = Vec::new();
    let skipped = visit(bytes, scope, |entry| entries.push(entry)).unwrap();
    (skipped, entries)
}

#[test]
fn test_trusted_region_scope_boundaries() {
    for keyspace in [0, 1, 0x787878, 0x780000, 0x007878, 0xffffff] {
        let mut r = region(keyspace);
        assert!(RecoveryScope::from_region(&r).is_some());
        // A sub-region still certifies the same prefix.
        r.set_start_key(Key::from_raw(&index_key(keyspace, 1, 1)).into_encoded());
        r.set_end_key(Key::from_raw(&index_key(keyspace, 1, 2)).into_encoded());
        assert!(RecoveryScope::from_region(&r).is_some());
        r.set_end_key(vec![]);
        assert!(RecoveryScope::from_region(&r).is_none());
        r.set_start_key(vec![]);
        assert!(RecoveryScope::from_region(&r).is_none());
    }
    let mut r = region(1);
    r.set_end_key(Key::from_raw(b"x\0\0\x03").into_encoded());
    assert!(RecoveryScope::from_region(&r).is_none());
    r.set_start_key(Key::from_raw(b"t").into_encoded());
    assert!(RecoveryScope::from_region(&r).is_none());
    r = region(1);
    r.set_end_key(r.get_start_key().to_vec());
    assert!(RecoveryScope::from_region(&r).is_none());
}

#[test]
fn test_all_key_length_low_bytes_and_following_records() {
    let mut cases = 0;
    for keyspace in [0, 1, 0x787878, 0x780000, 0x007878, 0xffffff] {
        let scope = RecoveryScope::from_region(&region(keyspace));
        let next = index_key(keyspace, 1, 2);
        let mut seen = [false; 256];
        for groups in 1..=256 {
            let key = index_key(keyspace, groups, 1);
            seen[key.len() & 255] = true;
            for delete in [false, true] {
                for duplicates in [1, 3] {
                    let build = |duplicates| {
                        let mut builder = batch(&key, delete, duplicates);
                        // Every supported next type, including ordinary shared entries;
                        // no shared-lock recovery is performed.
                        builder.append_type(CustomRaftLogType::Commit);
                        builder.append_commit(&next, 12345679000);
                        builder.append_type(CustomRaftLogType::Rollback);
                        builder.append_rollback(&next, 0, true);
                        builder.append_type(CustomRaftLogType::Rollback);
                        builder.append_rollback(&next, 123, false);
                        builder.append_type(CustomRaftLogType::SharedLockWritePut);
                        builder.append_shared_lock_write_put(&next, 200, b"write");
                        builder.append_type(CustomRaftLogType::SharedLockLockPut);
                        builder.append_shared_lock_lock_put(&next, b"lock");
                        builder.append_type(CustomRaftLogType::SharedLockLockDelete);
                        builder.append_shared_lock_lock_delete(&next);
                        builder.build()
                    };
                    let canonical = build(0);
                    let damaged = build(duplicates);
                    let (skipped, actual) = collect(damaged.get_data(), scope);
                    assert_eq!(skipped, duplicates);
                    assert_eq!(actual, collect(canonical.get_data(), scope).1);
                    cases += 1;
                }
            }
        }
        assert!(seen.iter().all(|seen| *seen));
    }
    assert_eq!(cases, 6144);
}

#[test]
fn test_resolve_lock_same_keyspace_without_region_scope() {
    let unbounded = Region::default();
    assert!(RecoveryScope::from_region(&unbounded).is_none());
    let mut cases = 0;
    for keyspace in [0, 1, 0x787878, 0x780000, 0x007878, 0xffffff] {
        let scope = RecoveryScope::from_region(&region(keyspace));
        let next = index_key(keyspace, 1, 2);
        for groups in 1..=256 {
            let key = index_key(keyspace, groups, 1);
            for commit_first in [false, true] {
                for delete in [false, true] {
                    let build = |duplicates| {
                        let mut builder = CustomBuilder::new();
                        builder.set_type(CustomRaftLogType::ResolveLock);
                        if commit_first {
                            builder.append_type(CustomRaftLogType::Commit);
                            builder.append_commit(&next, 12345679000);
                        }
                        builder.append_type(CustomRaftLogType::Rollback);
                        builder.append_rollback(&key, 12345678900, delete);
                        for _ in 0..duplicates {
                            builder.append_rollback(&key, 12345678900, false);
                        }
                        builder.append_type(CustomRaftLogType::Rollback);
                        builder.append_rollback(&next, 0, true);
                        builder.build()
                    };
                    let canonical = build(0);
                    let damaged = build(3);
                    let expected = collect(canonical.get_data(), scope).1;
                    let mut expected = expected.iter();
                    let skipped = CustomRaftLog::new_from_data(damaged.get_data())
                        .iterate_resolve_lock_entries_in_region(&unbounded, |entry| {
                            assert_eq!(Some(&entry), expected.next());
                        })
                        .unwrap();
                    assert_eq!(skipped, 3);
                    assert_eq!(expected.next(), None);
                    cases += 1;
                }
            }
        }
    }
    assert_eq!(cases, 6144);
}

#[test]
fn test_single_keyspace_anchor_still_requires_full_preflight() {
    let key = index_key(1, 26, 1);
    let mut builder = batch(&key, true, 2);
    let candidate_end = builder.buf.len();
    // A corrupted tagged suffix cannot redefine the trusted batch keyspace.
    builder.append_type(CustomRaftLogType::Commit);
    builder.append_commit(&index_key(2, 1, 2), 12345679000);
    let request = builder.build();
    let mut calls = 0;
    CustomRaftLog::new_from_data(request.get_data())
        .iterate_resolve_lock_entries_in_region(&Region::default(), |_| calls += 1)
        .unwrap_err();
    assert_eq!(calls, 0);
    let intact = &request.get_data()[..candidate_end];
    // Explicit region metadata wins over the anchor; a mismatch is an error.
    CustomRaftLog::new_from_data(intact)
        .iterate_resolve_lock_entries_in_region(&region(2), |_| calls += 1)
        .unwrap_err();
    assert_eq!(calls, 0);
    // Anchoring at the key is no substitute for validating the first payload.
    for cut in 3..(3 + key.len() + 11) {
        CustomRaftLog::new_from_data(&intact[..cut])
            .iterate_resolve_lock_entries_in_region(&Region::default(), |_| calls += 1)
            .unwrap_err();
        assert_eq!(calls, 0);
    }
    // Generic callers do not inherit the TiDB single-keyspace contract.
    visit(intact, None, |_| calls += 1).unwrap_err();
    assert_eq!(calls, 0);
}

#[test]
fn test_every_u16_wire_length_and_long_duplicate_runs() {
    let scope = RecoveryScope::from_region(&region(1));
    // Wire bounds, independent of which lengths a particular SQL type produces.
    for len in 5..=u16::MAX as usize {
        let mut key = vec![b'a'; len];
        key[..5].copy_from_slice(b"x\0\0\x01t");
        let delete = len % 2 == 0;
        let request = batch(&key, delete, 1).build();
        let (skipped, entries) = collect(request.get_data(), scope);
        assert_eq!(skipped, 1);
        assert_eq!(
            entries,
            [ResolveLockLogEntry::Rollback {
                key: &key,
                start_ts: 12345678900,
                delete_lock: delete,
            }]
        );
    }
    for groups in [26, 83, 141, 198, 255] {
        let key = index_key(1, groups, 1);
        for delete in [false, true] {
            let request = batch(&key, delete, 1000).build();
            let (skipped, entries) = collect(request.get_data(), scope);
            assert_eq!((skipped, entries.len()), (1000, 1));
        }
    }
    // TiDB metadata keys share the prefix-disjointness proof.
    let mut key = vec![b'a'; 258];
    key[..5].copy_from_slice(b"x\0\0\x01m");
    assert_eq!(
        collect(batch(&key, false, 2).build().get_data(), scope).0,
        2
    );
}

#[test]
fn test_prior_silent_misparse_preserves_every_following_rollback() {
    let scope = RecoveryScope::from_region(&region(1));
    for (tag, groups, overhead) in [(2, 26, 11), (3, 83, 12)] {
        let key = index_key(1, groups, 1);
        assert_eq!(key.len() as u8, tag);
        let fake_len = (key.len() >> 8) + 256 * key[0] as usize;
        let delta = fake_len + overhead - (key.len() + 11);
        let rows = (0..9).find(|r| (delta - 35 * r).is_multiple_of(9)).unwrap();
        let rem = delta - rows * 35;
        let indices = rem.div_ceil(36 + 9 * 256);
        let sum_groups = rem / 9 - 4 * indices;
        let build = |duplicates| {
            let mut builder = batch(&key, false, duplicates);
            for i in 0..rows {
                builder.append_type(CustomRaftLogType::Rollback);
                builder.append_rollback(&row_key(100 + i as u64), 12345678900, false);
            }
            for i in 0..indices {
                let g = sum_groups / indices + usize::from(i < sum_groups % indices);
                builder.append_type(CustomRaftLogType::Rollback);
                builder.append_rollback(&index_key(1, g, 100 + i as u64), 12345678900, false);
            }
            builder.build()
        };
        let damaged = build(1);
        let canonical = build(0);
        let (skipped, actual) = collect(damaged.get_data(), scope);
        assert_eq!(skipped, 1);
        assert_eq!(actual.len(), 1 + rows + indices);
        assert_eq!(actual, collect(canonical.get_data(), scope).1);
        // Missing provenance must not silently accept the alternative parse.
        let mut called = false;
        visit(damaged.get_data(), None, |_| called = true).unwrap_err();
        assert!(!called);
        // Debug formatting has no region metadata and must not itself panic.
        assert!(
            format!("{}", CustomRaftLog::new_from_data(damaged.get_data())).contains("ambiguous")
        );
    }
}

#[test]
fn test_truncated_and_non_equivalent_records_never_call_apply() {
    let scope = RecoveryScope::from_region(&region(1));
    for groups in [1, 26, 83, 141, 198, 255] {
        let key = index_key(1, groups, 1);
        let next = index_key(1, 1, 2);
        let mut builder = batch(&key, true, 2);
        let duplicate_end = builder.buf.len();
        builder.append_type(CustomRaftLogType::Commit);
        builder.append_commit(&next, 12345679000);
        let request = builder.build();
        let bytes = request.get_data();
        let payload_len = key.len() + 11;
        for cut in 0..bytes.len() {
            // The outer Raft framing/checksum must catch truncation exactly at
            // a record boundary; the inner codec cannot distinguish such a prefix.
            if cut == 2
                || (cut >= payload_len + 3 && (cut - 3) % payload_len == 0 && cut <= duplicate_end)
            {
                continue;
            }
            let mut calls = 0;
            assert!(
                visit(&bytes[..cut], scope, |_| calls += 1).is_err(),
                "len={} cut={}",
                key.len(),
                cut
            );
            assert_eq!(calls, 0);
        }
        for change in 0..6 {
            let mut invalid = bytes.to_vec();
            let duplicate = payload_len + 3;
            let at = match change {
                0 => duplicate + 2 + 5,           // different key
                1 => duplicate + 2 + key.len(),   // different timestamp
                2 => duplicate + payload_len - 1, // repeats lock deletion
                3 => payload_len + 2,             // invalid first deletion flag
                4 => duplicate_end + 3 + 3,       // next record belongs to another keyspace
                _ => bytes.len() - 1,             // append a partial record after valid ones
            };
            if change == 5 {
                invalid.push(3);
            } else {
                invalid[at] ^= if change == 3 { 3 } else { 1 };
            }
            let mut calls = 0;
            assert!(
                visit(&invalid, scope, |_| calls += 1).is_err(),
                "len={} change={}",
                key.len(),
                change
            );
            assert_eq!(calls, 0);
        }
    }
}

#[test]
fn test_timestamps_delete_only_and_missing_scope() {
    let scope = RecoveryScope::from_region(&region(1));
    let key = index_key(1, 26, 1);
    for ts in [1, 255, 256, 1 << 32, u64::MAX - 1, u64::MAX] {
        for delete in [false, true] {
            let mut builder = CustomBuilder::new();
            builder.set_type(CustomRaftLogType::ResolveLock);
            builder.append_type(CustomRaftLogType::Rollback);
            builder.append_rollback(&key, ts, delete);
            builder.append_rollback(&key, ts, false);
            let request = builder.build();
            assert_eq!(
                collect(request.get_data(), scope),
                (
                    1,
                    vec![ResolveLockLogEntry::Rollback {
                        key: &key,
                        start_ts: ts,
                        delete_lock: delete,
                    }]
                )
            );
            let mut calls = 0;
            visit(request.get_data(), None, |_| calls += 1).unwrap_err();
            assert_eq!(calls, 0);
        }
    }
    let mut builder = CustomBuilder::new();
    builder.set_type(CustomRaftLogType::ResolveLock);
    for _ in 0..2 {
        builder.append_type(CustomRaftLogType::Rollback);
        builder.append_rollback(&key, 0, true);
    }
    assert_eq!(collect(builder.build().get_data(), scope).0, 0);
    let mut builder = CustomBuilder::new();
    builder.set_type(CustomRaftLogType::ResolveLock);
    builder.append_type(CustomRaftLogType::Rollback);
    builder.append_rollback(&key, 0, true);
    builder.append_rollback(&key, 0, true);
    let mut calls = 0;
    visit(builder.build().get_data(), scope, |_| calls += 1).unwrap_err();
    assert_eq!(calls, 0);
}
