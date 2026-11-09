// Copyright 2026 PingCAP, Inc.

use engine_traits::{CF_DEFAULT, CF_LOCK, CF_WRITE};
use kvproto::{kvrpcpb::Context, raft_cmdpb::CustomRequest};
use rand::{SeedableRng, rngs::StdRng, seq::SliceRandom};
use rfstore::store::{
    CustomBuilder,
    rlog::{CustomRaftLog, CustomRaftLogType as LogType},
};
use tikv_kv::{Modify, WriteData};
use txn_types::{Key, Lock, LockType, ReqType, Write, WriteRef, WriteType};

use super::*;
use crate::raftkv::modifies_to_requests;

fn encode(modifies: Vec<Modify>, req: ReqType, one_pc: bool) -> Result<CustomRequest> {
    let mut data = WriteData::from_modifies(modifies);
    data.set_req_type(req);
    data.extra.one_pc = one_pc;
    modifies_to_requests(&Context::default(), &mut data)
}

fn write(key: &[u8], ty: WriteType, start: u64, commit: u64, value: Option<Vec<u8>>) -> Modify {
    Modify::Put(
        CF_WRITE,
        Key::from_raw(key).append_ts(commit.into()),
        Write::new(ty, start.into(), value).as_ref().to_bytes(),
    )
}

fn lock(key: &[u8], value: Option<Vec<u8>>) -> Modify {
    Modify::Put(
        CF_LOCK,
        Key::from_raw(key),
        Lock::new(
            LockType::Put,
            key.to_vec(),
            10.into(),
            3000,
            value,
            0.into(),
            0,
            0.into(),
        )
        .to_bytes(),
    )
}

fn delete(key: &[u8]) -> Modify {
    Modify::Delete(CF_LOCK, Key::from_raw(key))
}

#[test]
fn test_wire_length_boundaries() {
    check_entry_len(0, 0).unwrap();
    check_entry_len(u16::MAX as usize, u32::MAX as usize).unwrap();
    check_entry_len(u16::MAX as usize + 1, 0).unwrap_err();
    if let Some(too_long) = (u32::MAX as usize).checked_add(1) {
        check_entry_len(0, too_long).unwrap_err();
    }
    for length in [u16::MAX as usize, u16::MAX as usize + 1] {
        let key = vec![b'x'; length];
        for (req, one_pc, modifies) in [
            (ReqType::Prewrite, false, vec![lock(&key, Some(vec![]))]),
            (
                ReqType::Prewrite,
                true,
                vec![write(&key, WriteType::Put, 10, 20, Some(vec![]))],
            ),
            (
                ReqType::Commit,
                false,
                vec![write(&key, WriteType::Put, 10, 20, None)],
            ),
            (
                ReqType::Rollback,
                false,
                vec![write(&key, WriteType::Rollback, 10, 10, None)],
            ),
            (ReqType::ResolveLock, false, vec![delete(&key)]),
            (ReqType::PessimisticRollback, false, vec![delete(&key)]),
        ] {
            let result = encode(modifies, req, one_pc);
            if length <= u16::MAX as usize {
                result.unwrap();
            } else {
                assert!(result.unwrap_err().to_string().contains("key exceeds"));
            }
        }
    }
}

#[test]
fn test_repeated_rollbacks_each_have_a_tag() {
    let mut rng = StdRng::seed_from_u64(6660);
    // Exercise every possible low byte of the key length. Missing tags used
    // to make those length bytes look like record types to the strict decoder.
    for length in 256..512 {
        let key = vec![b'x'; length];
        for copies in [1, 2, 8] {
            for delete_lock in [false, true] {
                let mut modifies = vec![write(&key, WriteType::Rollback, 10, 10, None); copies];
                if delete_lock {
                    modifies.extend(vec![delete(&key); copies]);
                }
                modifies.shuffle(&mut rng);
                for req in [ReqType::Rollback, ReqType::ResolveLock] {
                    let request = encode(modifies.clone(), req.clone(), false).unwrap();
                    let log = CustomRaftLog::new_from_data(request.get_data());
                    let mut entries = vec![];
                    if req == ReqType::ResolveLock {
                        log.iterate_resolve_lock(|tp, k, ts, del| {
                            assert_eq!(tp, LogType::Rollback);
                            entries.push((k.to_vec(), ts, del));
                        });
                    } else {
                        log.iterate_rollback(|k, ts, del| entries.push((k.to_vec(), ts, del)));
                    }
                    let mut expected = vec![(key.clone(), 10, false); copies];
                    expected[0].2 = delete_lock;
                    assert_eq!(entries, expected);
                }
            }
        }
    }
}

#[test]
fn test_mixed_resolve_records_preserve_write_order() {
    let mut rng = StdRng::seed_from_u64(6681);
    for _ in 0..64 {
        let mut modifies = vec![
            write(b"commit", WriteType::Put, 10, 20, None),
            delete(b"commit"),
            write(b"rollback", WriteType::Rollback, 30, 30, None),
            delete(b"rollback"),
            write(b"rollback", WriteType::Rollback, 30, 30, None),
            delete(b"cleanup"),
        ];
        modifies.shuffle(&mut rng);
        let mut deleted_rollback = false;
        let mut expected = vec![];
        for modify in &modifies {
            if let Modify::Put(CF_WRITE, key, value) = modify {
                let rollback = WriteRef::parse(value).unwrap().write_type == WriteType::Rollback;
                let del = !rollback || !std::mem::replace(&mut deleted_rollback, true);
                expected.push((
                    if rollback {
                        LogType::Rollback
                    } else {
                        LogType::Commit
                    },
                    key.to_raw().unwrap(),
                    key.decode_ts().unwrap().into_inner(),
                    del,
                ));
            }
        }
        expected.push((LogType::Rollback, b"cleanup".to_vec(), 0, true));
        let request = encode(modifies, ReqType::ResolveLock, false).unwrap();
        let mut entries = vec![];
        CustomRaftLog::new_from_data(request.get_data()).iterate_resolve_lock(|tp, k, ts, del| {
            entries.push((tp, k.to_vec(), ts, del));
        });
        assert_eq!(entries, expected);
    }
}

#[test]
fn test_existing_value_encodings_unchanged() {
    for value in [vec![], vec![42; 16], vec![42; 512]] {
        let short = (value.len() <= txn_types::SHORT_VALUE_MAX_LEN).then(|| value.clone());
        let default = short.is_none().then(|| {
            Modify::Put(
                CF_DEFAULT,
                Key::from_raw(b"k").append_ts(10.into()),
                value.clone(),
            )
        });
        let mut modifies = vec![lock(b"k", short.clone())];
        modifies.extend(default.clone());
        let result = encode(modifies, ReqType::Prewrite, false).unwrap();
        let Modify::Put(_, _, expected_lock) = lock(b"k", Some(value.clone())) else {
            unreachable!()
        };
        let mut expected = CustomBuilder::new();
        expected.set_type(LogType::Prewrite);
        expected.append_lock(b"k", &expected_lock);
        assert_eq!(result.get_data(), expected.build().get_data());

        let mut modifies = vec![write(b"k", WriteType::Put, 10, 20, short), delete(b"k")];
        modifies.extend(default);
        let result = encode(modifies, ReqType::Prewrite, true).unwrap();
        let mut expected = CustomBuilder::new();
        expected.set_type(LogType::OnePc);
        expected.append_one_pc(b"k", &value, false, true, 10, 20);
        assert_eq!(result.get_data(), expected.build().get_data());
    }
}

#[test]
fn test_no_new_producer_shape_or_timestamp_checks() {
    // Compact Commit consumes the key/timestamp only; neither a lock delete
    // nor parsing the discarded Write value is required by its format.
    let modifies = vec![Modify::Put(
        CF_WRITE,
        Key::from_raw(b"k").append_ts(0.into()),
        vec![],
    )];
    let result = encode(modifies, ReqType::Commit, false).unwrap();
    let mut expected = CustomBuilder::new();
    expected.set_type(LogType::Commit);
    expected.append_commit(b"k", 0);
    assert_eq!(result.get_data(), expected.build().get_data());

    // Mixed logs need only the WriteType discriminator. Other Write fields
    // are not serialized into a compact Commit/Rollback payload.
    let mut write_type_only = Write::new(WriteType::Rollback, 10.into(), None)
        .as_ref()
        .to_bytes();
    write_type_only.truncate(1);
    let result = encode(
        vec![Modify::Put(
            CF_WRITE,
            Key::from_raw(b"k").append_ts(10.into()),
            write_type_only,
        )],
        ReqType::ResolveLock,
        false,
    )
    .unwrap();
    let mut expected = CustomBuilder::new();
    expected.set_type(LogType::ResolveLock);
    expected.append_type(LogType::Rollback);
    expected.append_rollback(b"k", 10, false);
    assert_eq!(result.get_data(), expected.build().get_data());

    // Ignored rollback auxiliaries do not acquire new format/size constraints.
    let result = encode(
        vec![
            write(b"k", WriteType::Rollback, 10, 10, None),
            Modify::Put(
                CF_LOCK,
                Key::from_raw(&vec![0; u16::MAX as usize + 1]),
                vec![],
            ),
        ],
        ReqType::Rollback,
        false,
    )
    .unwrap();
    let mut expected = CustomBuilder::new();
    expected.set_type(LogType::Rollback);
    expected.append_rollback(b"k", 10, false);
    assert_eq!(result.get_data(), expected.build().get_data());
}

#[test]
fn test_checked_parsers_preserve_valid_values_and_extensions() {
    for value in [None, Some(vec![]), Some(vec![42; 16]), Some(vec![42; 512])] {
        let Modify::Put(_, _, mut bytes) = lock(b"k", value.clone()) else {
            unreachable!()
        };
        // Unknown trailing metadata remains forward compatible.
        bytes.extend_from_slice(&[0xff, 0, 1]);
        let ordinary = txn_types::parse_non_shared_lock(&bytes).unwrap();
        let (mut checked, borrowed) = Lock::parse_with_value_ref_checked(&bytes).unwrap();
        assert_eq!(borrowed, value.as_deref());
        checked.short_value = borrowed.map(<[u8]>::to_vec);
        assert_eq!(checked, ordinary);
    }
    for ty in [
        WriteType::Put,
        WriteType::Delete,
        WriteType::Lock,
        WriteType::Rollback,
    ] {
        for value in [None, Some(vec![]), Some(vec![42; 16])] {
            let mut bytes = Write::new(ty, 10.into(), value).as_ref().to_bytes();
            bytes.extend_from_slice(&[0xff, 0, 1]);
            assert!(WriteRef::parse_checked(&bytes).unwrap() == WriteRef::parse(&bytes).unwrap());
        }
    }
}

#[test]
fn test_truncated_fields_return_errors_in_all_builds() {
    let lock_modify = lock(b"k", Some(vec![42; 32]));
    let write_modify = write(b"k", WriteType::Put, 10, 20, Some(vec![42; 32]));
    for (modify, one_pc) in [(lock_modify, false), (write_modify, true)] {
        let Modify::Put(cf, key, value) = modify else {
            unreachable!()
        };
        for cut in 1..=32 {
            encode(
                vec![Modify::Put(
                    cf,
                    key.clone(),
                    value[..value.len() - cut].to_vec(),
                )],
                ReqType::Prewrite,
                one_pc,
            )
            .unwrap_err();
        }
    }
    use tikv_util::codec::number::NumberEncoder;
    let Modify::Put(cf, key, mut value) = lock(b"k", Some(vec![])) else {
        unreachable!()
    };
    value.push(b'r');
    value.encode_var_u64(u64::MAX).unwrap();
    encode(vec![Modify::Put(cf, key, value)], ReqType::Prewrite, false).unwrap_err();
}
