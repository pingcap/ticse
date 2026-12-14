// Copyright 2020 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::fmt::{Debug, Formatter};

use collections::HashMap;
use engine_traits::{CF_DEFAULT, CF_LOCK, CF_WRITE};
use kvproto::{
    errorpb,
    raft_cmdpb::{AdminCmdType, CmdType, Request},
};
use raftstore::coprocessor::{Cmd, CmdBatch, ObserveLevel, TxnFileCdcRecord};
use tikv_util::Either;
use txn_types::{
    Key, Lock, LockType, TimeStamp, Value, Write, WriteBatchFlags, WriteRef, WriteType,
};

#[derive(Debug, PartialEq)]
pub enum ChangeRow {
    Prewrite {
        key: Key,
        start_ts: TimeStamp,
        lock_type: LockType,
        value: Option<Value>,
    },
    Commit {
        key: Key,
        write_type: WriteType,
        // In some cases a rollback will be done by just deleting the lock, need to lookup Resolver
        // to untrack lock and get start ts from it.
        start_ts: Option<TimeStamp>,
        commit_ts: Option<TimeStamp>,
    },
    OnePc {
        key: Key,
        write_type: WriteType,
        commit_ts: TimeStamp,
        value: Option<Value>,
    },
    IngestSsT,
    /// A txn file (CSE big transaction) is locked in the region. Txn file locks
    /// are not written into the lock CF row by row, they are referenced by the
    /// region as a whole, so the resolver tracks them by a synthetic key per
    /// `start_ts`.
    TxnFileLock {
        start_ts: TimeStamp,
    },
    /// A txn file is committed or rolled back in the region.
    TxnFileFinish {
        start_ts: TimeStamp,
    },
}

/// Prefix of the synthetic resolver key used to track a txn file lock. Raw
/// user keys (API v1 `t`/`m` prefixed, API v2 keyspace prefixed) never start
/// with `0xff 0xfe`, so it can not collide with a real lock key.
const TXN_FILE_LOCK_KEY_PREFIX: &[u8] = b"\xff\xfe__rts_txn_file__";

/// Returns the synthetic raw key the resolver uses to track the txn file lock
/// of `start_ts`.
pub fn txn_file_lock_key(start_ts: TimeStamp) -> Vec<u8> {
    let mut key = Vec::with_capacity(TXN_FILE_LOCK_KEY_PREFIX.len() + 8);
    key.extend_from_slice(TXN_FILE_LOCK_KEY_PREFIX);
    key.extend_from_slice(&start_ts.into_inner().to_be_bytes());
    key
}

#[allow(clippy::large_enum_variant)]
pub enum ChangeLog {
    Error(errorpb::Error),
    Rows { index: u64, rows: Vec<ChangeRow> },
    Admin(AdminCmdType),
}

impl ChangeLog {
    pub fn encode_change_log(region_id: u64, batch: CmdBatch) -> Vec<ChangeLog> {
        batch
            .into_iter(region_id)
            .map(|cmd| {
                let Cmd {
                    index,
                    term: _,
                    mut request,
                    mut response,
                    cdc_extra,
                } = cmd;
                if !response.get_header().has_error() {
                    if !request.has_admin_request() {
                        let flags =
                            WriteBatchFlags::from_bits_truncate(request.get_header().get_flags());
                        let is_one_pc = flags.contains(WriteBatchFlags::ONE_PC);
                        let (changes, has_ingest_sst) = group_row_changes(request.requests.into());
                        let mut rows = Self::encode_rows(changes, is_one_pc);
                        if has_ingest_sst {
                            rows.push(ChangeRow::IngestSsT);
                        }
                        if let Some(record) = cdc_extra.txn_file.as_ref() {
                            Self::encode_txn_file_rows(region_id, record, &mut rows);
                        }
                        ChangeLog::Rows { index, rows }
                    } else {
                        ChangeLog::Admin(request.take_admin_request().get_cmd_type())
                    }
                } else {
                    let err_header = response.mut_header().take_error();
                    ChangeLog::Error(err_header)
                }
            })
            .collect()
    }

    fn encode_txn_file_rows(region_id: u64, record: &TxnFileCdcRecord, rows: &mut Vec<ChangeRow>) {
        let txn_file_refs = match record.unmarshal_txn_file_refs() {
            Ok(refs) => refs,
            Err(e) => {
                // The record is produced by raftstore from a valid write batch
                // property, a decode failure means a bug.
                panic!(
                    "resolved-ts failed to unmarshal txn file refs, region {}: {:?}",
                    region_id, e
                );
            }
        };
        for txn_file_ref in txn_file_refs.get_txn_file_refs() {
            let start_ts = TimeStamp::new(txn_file_ref.get_start_ts());
            // A txn file ref without user meta is a lock, otherwise it is a
            // commit or rollback (see `kvengine::util::TxnFileRefExt`).
            if txn_file_ref.get_user_meta().is_empty() {
                rows.push(ChangeRow::TxnFileLock { start_ts });
            } else {
                rows.push(ChangeRow::TxnFileFinish { start_ts });
            }
        }
    }

    fn encode_rows(changes: HashMap<Key, RowChange>, is_one_pc: bool) -> Vec<ChangeRow> {
        changes
            .into_iter()
            .filter_map(|(key, row)| match (row.write, row.lock, row.default) {
                (Some(KeyOp::Put(mut commit_ts, write)), _, default) => {
                    decode_write(key.as_encoded(), &write, true).map(|write| {
                        let Write {
                            short_value,
                            start_ts,
                            write_type,
                            ..
                        } = write;
                        let value = default.map_or(short_value, |v| Some(v.into_put().1));
                        if is_one_pc {
                            ChangeRow::OnePc {
                                commit_ts: commit_ts.unwrap_or_default(),
                                write_type,
                                value,
                                key,
                            }
                        } else {
                            if write.write_type == WriteType::Rollback {
                                commit_ts = None;
                            }
                            ChangeRow::Commit {
                                key,
                                commit_ts,
                                start_ts: Some(start_ts),
                                write_type,
                            }
                        }
                    })
                }
                (None, Some(KeyOp::Put(_, lock)), default) => decode_lock(key.as_encoded(), &lock)
                    .map(|lock| {
                        let Lock {
                            short_value,
                            ts,
                            lock_type,
                            ..
                        } = lock;
                        let value = default.map_or(short_value, |v| Some(v.into_put().1));
                        ChangeRow::Prewrite {
                            key,
                            start_ts: ts,
                            lock_type,
                            value,
                        }
                    }),
                (None, Some(KeyOp::Delete), _) => Some(ChangeRow::Commit {
                    key,
                    commit_ts: None,
                    start_ts: None,
                    write_type: WriteType::Rollback,
                }),
                other => panic!("unexpected row pattern {:?}", other),
            })
            .collect()
    }
}

pub(crate) fn decode_write(key: &[u8], value: &[u8], is_apply: bool) -> Option<Write> {
    let write = WriteRef::parse(value).ok()?.to_owned();
    // Drop the record it self but keep only the overlapped rollback information if
    // gc_fence exists.
    if is_apply && write.gc_fence.is_some() {
        // `gc_fence` is set means the write record has been rewritten.
        // Currently the only case is writing overlapped_rollback. And in this case we
        // can safely ignore the writing operation.
        assert!(write.has_overlapped_rollback);
        assert_ne!(write.write_type, WriteType::Rollback);
        return None;
    }
    match write.write_type {
        WriteType::Put | WriteType::Delete | WriteType::Rollback => Some(write),
        other => {
            debug!("skip write record"; "write" => ?other, "key" => log_wrappers::Value(key));
            None
        }
    }
}

#[cfg_attr(not(debug_assertions), allow(unused_variables))]
pub(crate) fn decode_lock(key: &[u8], value: &[u8]) -> Option<Lock> {
    match txn_types::decode_lock_type(value).ok()? {
        LockType::Put | LockType::Delete => match txn_types::parse_lock(value).ok()? {
            Either::Left(lock) => Some(lock),
            Either::Right(..) => unreachable!("lock type Put/Delete cannot be SharedLocks"),
        },
        _ => {
            // Resolved-ts only tracks locks that can postpone visibility of a
            // user data change. Plain `Lock`, pessimistic locks, and
            // shared-lock wrappers do not carry row values on the lock CF
            // path, so they must not hold back resolved-ts here.
            //
            // Intentionally do not distinguish shared pessimistic holders from
            // shared prewrite holders here: both stages are ignored until a
            // later write-CF record appears, and that later record is what
            // resolved-ts cares about.
            #[cfg(debug_assertions)]
            {
                match txn_types::parse_lock(value).ok()? {
                    Either::Left(lock) => {
                        debug!("skip lock record";
                            "type" => ?lock.lock_type,
                            "start_ts" => ?lock.ts,
                            "key" => log_wrappers::Value(key),
                            "for_update_ts" => ?lock.for_update_ts);
                    }
                    Either::Right(shared_locks) => {
                        debug!("skip shared locks record";
                            "key" => log_wrappers::Value(key),
                            "len" => shared_locks.len());
                    }
                };
            }
            None
        }
    }
}

enum KeyOp {
    Put(Option<TimeStamp>, Vec<u8>),
    Delete,
}

impl Debug for KeyOp {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            KeyOp::Put(ts, value) => {
                write!(
                    f,
                    "Put(ts:{:?}, value:{:?})",
                    ts,
                    log_wrappers::Value(value)
                )
            }
            KeyOp::Delete => write!(f, "Delete"),
        }
    }
}

impl KeyOp {
    fn into_put(self) -> (Option<TimeStamp>, Vec<u8>) {
        match self {
            KeyOp::Put(ts, value) => (ts, value),
            KeyOp::Delete => unreachable!(),
        }
    }
}

#[derive(Default, Debug)]
struct RowChange {
    write: Option<KeyOp>,
    lock: Option<KeyOp>,
    default: Option<KeyOp>,
}

fn is_tracked_lock(value: &[u8]) -> bool {
    matches!(
        txn_types::decode_lock_type(value),
        Ok(LockType::Put | LockType::Delete)
    )
}

fn group_row_changes(requests: Vec<Request>) -> (HashMap<Key, RowChange>, bool) {
    let mut changes: HashMap<Key, RowChange> = HashMap::default();
    // The changes about default cf was recorded here and need to be matched with a
    // `write` or a `lock`.
    let mut unmatched_default = HashMap::default();
    let mut has_ingest_sst = false;
    for mut req in requests {
        match req.get_cmd_type() {
            CmdType::IngestSst => {
                has_ingest_sst = true;
            }
            CmdType::Put => {
                let mut put = req.take_put();
                let key = Key::from_encoded(put.take_key());
                let value = put.take_value();
                match put.cf.as_str() {
                    CF_WRITE => {
                        if let Ok(ts) = key.decode_ts() {
                            let key = key.truncate_ts().unwrap();
                            let row = changes.entry(key).or_default();
                            // A CSE write batch may carry several write records
                            // of one user key (e.g. batched resolve lock). Keep
                            // the latest one, like the final engine state.
                            if row.write.is_some() {
                                debug!("resolved ts: duplicated write record in one cmd";
                                    "commit_ts" => ?ts);
                            }
                            row.write = Some(KeyOp::Put(Some(ts), value));
                        }
                    }
                    CF_LOCK => {
                        let row = changes.entry(key).or_default();
                        // A CSE write batch may put the lock of one key more
                        // than once (e.g. a resolve-lock upgrade hint followed
                        // by the final lock). Prefer the lock that resolved-ts
                        // tracks (Put/Delete), otherwise keep the latest one.
                        let keep_existing = match &row.lock {
                            Some(KeyOp::Put(_, old)) => {
                                is_tracked_lock(old) && !is_tracked_lock(&value)
                            }
                            _ => false,
                        };
                        if !keep_existing {
                            row.lock = Some(KeyOp::Put(None, value));
                        }
                    }
                    "" | CF_DEFAULT => {
                        if let Ok(ts) = key.decode_ts() {
                            let key = key.truncate_ts().unwrap();
                            unmatched_default.insert(key, KeyOp::Put(Some(ts), value));
                        }
                    }
                    other => {
                        debug!("resolved ts invalid cf {}", other);
                    }
                }
            }
            CmdType::Delete => {
                let mut delete = req.take_delete();
                match delete.cf.as_str() {
                    CF_LOCK => {
                        let key = Key::from_encoded(delete.take_key());
                        let row = changes.entry(key).or_default();
                        row.lock = Some(KeyOp::Delete);
                    }
                    "" | CF_WRITE | CF_DEFAULT => {}
                    other => {
                        debug!("resolved ts invalid cf {}", other);
                    }
                }
            }
            _ => {
                debug!(
                    "skip other command";
                    "command" => ?req,
                );
            }
        }
    }
    for (key, default) in unmatched_default {
        if let Some(row) = changes.get_mut(&key) {
            row.default = Some(default);
        }
    }
    (changes, has_ingest_sst)
}

/// Filter non-lock related data (i.e `default_cf` data), the implement is
/// subject to how `group_row_changes` and `encode_rows` encode `ChangeRow`
#[allow(dead_code)]
pub fn lock_only_filter(mut cmd_batch: CmdBatch) -> Option<CmdBatch> {
    if cmd_batch.is_empty() {
        return None;
    }
    match cmd_batch.level {
        ObserveLevel::None => None,
        ObserveLevel::All => Some(cmd_batch),
        ObserveLevel::LockRelated => {
            for cmd in &mut cmd_batch.cmds {
                let mut requests = cmd.request.take_requests().into_vec();
                requests.retain(|req| {
                    let cf = match req.get_cmd_type() {
                        CmdType::Put => req.get_put().cf.as_str(),
                        CmdType::Delete => req.get_delete().cf.as_str(),
                        _ => "",
                    };
                    cf == CF_LOCK || cf == CF_WRITE || req.get_cmd_type() == CmdType::IngestSst
                });
                cmd.request.set_requests(requests.into());
            }
            Some(cmd_batch)
        }
    }
}

#[cfg(test)]
mod shared_lock_tests {
    use tikv_kv::Modify;
    use txn_types::{Key, Lock, LockType, SharedLocks, TimeStamp};

    use super::{ChangeLog, group_row_changes};

    #[test]
    fn test_cmd_encode_skips_shared_lock_prewrite() {
        let key = Key::from_raw(b"k1");
        let mut shared_locks = SharedLocks::new();
        shared_locks
            .insert_lock(Lock::new(
                LockType::Lock,
                b"primary".to_vec(),
                10.into(),
                3000,
                None,
                TimeStamp::zero(),
                1,
                TimeStamp::zero(),
            ))
            .unwrap();

        let reqs = vec![Modify::PutLock(key, shared_locks.to_bytes()).into()];
        let (changes, has_ingest_sst) = group_row_changes(reqs);

        assert!(!has_ingest_sst);
        assert!(ChangeLog::encode_rows(changes, false).is_empty());
    }
}

#[cfg(test)]
#[cfg(NO_NEXT_GEN_COMPATIBLE)]
mod tests {
    use concurrency_manager::ConcurrencyManager;
    use kvproto::{
        kvrpcpb::{AssertionLevel, PrewriteRequestPessimisticAction::*},
        raft_cmdpb::{CmdType, Request},
    };
    use tikv::storage::{
        Engine,
        kv::{MockEngineBuilder, TestEngineBuilder},
        mvcc::{Mutation, MvccTxn, SnapshotReader, tests::write},
        txn::{
            CommitKind, TransactionKind, TransactionProperties, commands::one_pc_commit, prewrite,
            tests::*,
        },
    };
    use tikv_kv::Modify;
    use txn_types::{Key, LockType, WriteType};

    use super::{ChangeLog, ChangeRow, group_row_changes};

    #[test]
    fn test_cmd_encode() {
        let base_engine = TestEngineBuilder::new().build().unwrap();
        let mut engine = MockEngineBuilder::from_engine(base_engine).build();

        let mut put = kvproto::raft_cmdpb::PutRequest::default();
        put.set_key(Key::from_raw(b"k1").into_encoded());
        put.set_value(b"v1".to_vec());
        let mut request = Request::default();
        request.set_cmd_type(CmdType::Put);
        request.set_put(put);
        let mut reqs = vec![request];
        let mut req = Request::default();
        req.set_cmd_type(CmdType::IngestSst);
        reqs.push(req);
        let (changes, has_ingest_sst) = group_row_changes(reqs);
        assert_eq!(has_ingest_sst, true);
        assert!(ChangeLog::encode_rows(changes, false).is_empty());

        must_prewrite_put(&mut engine, b"k1", b"v1", b"k1", 1);
        must_commit(&mut engine, b"k1", 1, 2);

        must_prewrite_put(&mut engine, b"k1", b"v2", b"k1", 3);
        must_rollback(&mut engine, b"k1", 3, false);

        must_prewrite_put(&mut engine, b"k1", &[b'v'; 512], b"k1", 4);
        must_commit(&mut engine, b"k1", 4, 5);

        must_prewrite_put(&mut engine, b"k1", b"v3", b"pk", 5);
        must_rollback(&mut engine, b"k1", 5, false);

        must_prewrite_put(&mut engine, b"k1", b"v4", b"k1", 6);
        must_commit(&mut engine, b"k1", 6, 7);

        must_prewrite_put(&mut engine, b"k1", b"v5", b"k1", 7);
        must_rollback(&mut engine, b"k1", 7, true);

        let k1 = Key::from_raw(b"k1");
        let rows: Vec<_> = engine
            .take_last_modifies()
            .into_iter()
            .flat_map(|m| {
                let reqs: Vec<Request> = m.into_iter().map(Into::into).collect();
                let (changes, has_ingest_sst) = group_row_changes(reqs);
                assert_eq!(has_ingest_sst, false);
                ChangeLog::encode_rows(changes, false)
            })
            .collect();

        let expected = vec![
            ChangeRow::Prewrite {
                key: k1.clone(),
                start_ts: 1.into(),
                value: Some(b"v1".to_vec()),
                lock_type: LockType::Put,
            },
            ChangeRow::Commit {
                key: k1.clone(),
                start_ts: Some(1.into()),
                commit_ts: Some(2.into()),
                write_type: WriteType::Put,
            },
            ChangeRow::Prewrite {
                key: k1.clone(),
                start_ts: 3.into(),
                value: Some(b"v2".to_vec()),
                lock_type: LockType::Put,
            },
            ChangeRow::Commit {
                key: k1.clone(),
                start_ts: Some(3.into()),
                commit_ts: None,
                write_type: WriteType::Rollback,
            },
            ChangeRow::Prewrite {
                key: k1.clone(),
                start_ts: 4.into(),
                value: Some(vec![b'v'; 512]),
                lock_type: LockType::Put,
            },
            ChangeRow::Commit {
                key: k1.clone(),
                start_ts: Some(4.into()),
                commit_ts: Some(5.into()),
                write_type: WriteType::Put,
            },
            ChangeRow::Prewrite {
                key: k1.clone(),
                start_ts: 5.into(),
                value: Some(b"v3".to_vec()),
                lock_type: LockType::Put,
            },
            ChangeRow::Commit {
                key: k1.clone(),
                start_ts: None,
                commit_ts: None,
                write_type: WriteType::Rollback,
            },
            ChangeRow::Prewrite {
                key: k1.clone(),
                start_ts: 6.into(),
                value: Some(b"v4".to_vec()),
                lock_type: LockType::Put,
            },
            ChangeRow::Commit {
                key: k1.clone(),
                start_ts: Some(6.into()),
                commit_ts: Some(7.into()),
                write_type: WriteType::Put,
            },
            ChangeRow::Prewrite {
                key: k1.clone(),
                start_ts: 7.into(),
                value: Some(b"v5".to_vec()),
                lock_type: LockType::Put,
            },
            // Rollback of the txn@start_ts=7 will be missing as overlapped rollback is not
            // hanlded.
        ];
        assert_eq!(rows, expected);

        let snapshot = engine.snapshot(Default::default()).unwrap();
        let cm = ConcurrencyManager::new_for_test(42.into());
        let mut txn = MvccTxn::new(10.into(), cm);
        let mut reader = SnapshotReader::new(10.into(), snapshot, true);
        prewrite(
            &mut txn,
            &mut reader,
            &TransactionProperties {
                start_ts: 10.into(),
                kind: TransactionKind::Optimistic(false),
                commit_kind: CommitKind::OnePc(50.into()),
                primary: b"k1",
                txn_size: 2,
                lock_ttl: 2000,
                min_commit_ts: 10.into(),
                need_old_value: false,
                is_retry_request: false,
                assertion_level: AssertionLevel::Off,
                txn_source: 0,
            },
            Mutation::make_put(k1.clone(), b"v4".to_vec()),
            &None,
            SkipPessimisticCheck,
            None,
        )
        .unwrap();
        one_pc_commit(true, &mut txn, 10.into());
        write(&engine, &Default::default(), txn.into_modifies());
        let one_pc_row = engine
            .take_last_modifies()
            .into_iter()
            .flat_map(|m| {
                let reqs = m.into_iter().map(Into::into).collect();
                let (changes, has_ingest_sst) = group_row_changes(reqs);
                assert_eq!(has_ingest_sst, false);
                ChangeLog::encode_rows(changes, true)
            })
            .last()
            .unwrap();
        assert_eq!(
            one_pc_row,
            ChangeRow::OnePc {
                key: k1,
                write_type: WriteType::Put,
                commit_ts: 10.into(),
                value: Some(b"v4".to_vec()),
            }
        )
    }
}
