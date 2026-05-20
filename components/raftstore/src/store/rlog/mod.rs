// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use std::mem;

use byteorder::{ByteOrder, LittleEndian};
use bytes::{Buf, BufMut};
use kvproto::raft_cmdpb::{CustomRequest, RaftCmdRequest};
use protobuf::Message;

use crate::errors::Result;

pub fn get_custom_log(req: &RaftCmdRequest) -> Option<CustomRaftLog<'_>> {
    if !req.has_custom_request() {
        return None;
    }
    Some(CustomRaftLog {
        data: req.get_custom_request().get_data(),
    })
}

pub type CustomRaftlogType = u8;

pub const TYPE_PREWRITE: CustomRaftlogType = 1;
pub const TYPE_COMMIT: CustomRaftlogType = 2;
pub const TYPE_ROLLBACK: CustomRaftlogType = 3;
pub const TYPE_PESSIMISTIC_LOCK: CustomRaftlogType = 4;
pub const TYPE_PESSIMISTIC_ROLLBACK: CustomRaftlogType = 5;
pub const TYPE_ONE_PC: CustomRaftlogType = 6;
pub const TYPE_ENGINE_META: CustomRaftlogType = 7;
pub const TYPE_RESOLVE_LOCK: CustomRaftlogType = 8;
pub const TYPE_SWITCH_MEM_TABLE: CustomRaftlogType = 9;
pub const TYPE_TRIGGER_TRIM_OVER_BOUND: CustomRaftlogType = 10;
// 11 is a historical TriggerMajorCompaction id. Do not reuse it for new log
// types because old TiFlash proxy builds may still treat it as a no-op.
pub const TYPE_TRIGGER_MAJOR_COMPACTION: CustomRaftlogType = 11;
pub const TYPE_TXN_FILE_REF: CustomRaftlogType = 12;
pub const TYPE_SHARED_LOCK_WRITE_PUT: CustomRaftlogType = 13;
pub const TYPE_SHARED_LOCK_LOCK_PUT: CustomRaftlogType = 14;
pub const TYPE_SHARED_LOCK_LOCK_DELETE: CustomRaftlogType = 15;
pub const TYPE_SHARED_LOCK_MODIFIES: CustomRaftlogType = 16;

const HEADER_SIZE: usize = 2;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
enum SharedLockModifyOp {
    WritePut = 1,
    LockPut = 2,
    LockDelete = 3,
}

impl From<u8> for SharedLockModifyOp {
    fn from(v: u8) -> Self {
        match v {
            1 => SharedLockModifyOp::WritePut,
            2 => SharedLockModifyOp::LockPut,
            3 => SharedLockModifyOp::LockDelete,
            _ => panic!("unexpected shared-lock modify op: {:?}", v),
        }
    }
}

/// A borrowed shared-lock raft-log mutation.
///
/// TiKV applies `WritePut` to the Write CF. Lock CF shared-lock metadata is
/// represented for compatibility, but TiFlash proxy can ignore it because
/// shared locks are bypassed on the TiFlash read path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SharedLockModifyRef<'a> {
    WritePut {
        key: &'a [u8],
        commit_ts: u64,
        value: &'a [u8],
    },
    LockPut {
        key: &'a [u8],
        value: &'a [u8],
    },
    LockDelete {
        key: &'a [u8],
    },
}

/// A borrowed entry from a resolve-lock custom raft log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResolveLockLogEntry<'a> {
    Commit {
        key: &'a [u8],
        commit_ts: u64,
    },
    Rollback {
        key: &'a [u8],
        start_ts: u64,
        delete_lock: bool,
    },
    SharedLockModify(SharedLockModifyRef<'a>),
}

fn decode_key(mut data: &[u8]) -> (&[u8], &[u8]) {
    let key_len = data.get_u16_le() as usize;
    let key = &data[..key_len];
    (&data[key_len..], key)
}

fn decode_value(mut data: &[u8]) -> (&[u8], &[u8]) {
    let val_len = data.get_u32_le() as usize;
    let val = &data[..val_len];
    (&data[val_len..], val)
}

fn decode_lock_put_payload(data: &[u8]) -> (&[u8], SharedLockModifyRef<'_>) {
    let (data, key) = decode_key(data);
    let (data, value) = decode_value(data);
    (data, SharedLockModifyRef::LockPut { key, value })
}

fn decode_lock_delete_payload(data: &[u8]) -> (&[u8], SharedLockModifyRef<'_>) {
    let (data, key) = decode_key(data);
    (data, SharedLockModifyRef::LockDelete { key })
}

fn decode_write_payload(mut data: &[u8]) -> (&[u8], SharedLockModifyRef<'_>) {
    let (rest, key) = decode_key(data);
    data = rest;
    let commit_ts = data.get_u64_le();
    let (data, value) = decode_value(data);
    (
        data,
        SharedLockModifyRef::WritePut {
            key,
            commit_ts,
            value,
        },
    )
}

// CustomRaftLog is the raft log format for unistore to store
// Prewrite/Commit/PessimisticLock.  | type(1) | version(1) | entries
//
// It reduces the cost of marshal/unmarshal and avoid DB lookup during apply.
#[derive(Debug)]
pub struct CustomRaftLog<'a> {
    pub(crate) data: &'a [u8],
}

impl<'a> CustomRaftLog<'a> {
    pub fn new_from_data(data: &'a [u8]) -> Self {
        Self { data }
    }

    pub fn get_type(&self) -> CustomRaftlogType {
        self.data[0] as CustomRaftlogType
    }

    // F: (key, val)
    pub fn iterate_lock<F>(&self, mut f: F)
    where
        F: FnMut(&[u8], &[u8]),
    {
        let mut i = HEADER_SIZE;
        while i < self.data.len() {
            let key_len = LittleEndian::read_u16(&self.data[i..]) as usize;
            i += 2;
            let key = &self.data[i..i + key_len];
            i += key_len;
            let val_len = LittleEndian::read_u32(&self.data[i..]) as usize;
            i += 4;
            let val = &self.data[i..i + val_len];
            i += val_len;
            f(key, val)
        }
    }

    // F: (key, commit_ts)
    pub fn iterate_commit<F>(&self, mut f: F)
    where
        F: FnMut(&[u8], u64),
    {
        let mut i = HEADER_SIZE;
        while i < self.data.len() {
            let key_len = LittleEndian::read_u16(&self.data[i..]) as usize;
            i += 2;
            let key = &self.data[i..i + key_len];
            i += key_len;
            let commit_ts = LittleEndian::read_u64(&self.data[i..]);
            i += 8;
            f(key, commit_ts)
        }
    }

    // F: (key, val, is_extra, del_lock, start_ts, commit_ts)
    pub fn iterate_one_pc<F>(&self, mut f: F)
    where
        F: FnMut(&[u8], &[u8], bool, bool, u64, u64),
    {
        let mut i = HEADER_SIZE;
        while i < self.data.len() {
            let key_len = LittleEndian::read_u16(&self.data[i..]) as usize;
            i += 2;
            let key = &self.data[i..i + key_len];
            i += key_len;
            let val_len = LittleEndian::read_u32(&self.data[i..]) as usize;
            i += 4;
            let val = &self.data[i..i + val_len];
            i += val_len;
            let is_extra = self.data[i] > 0;
            i += 1;
            let del_lock = self.data[i] > 0;
            i += 1;
            let start_ts = LittleEndian::read_u64(&self.data[i..]);
            i += 8;
            let commit_ts = LittleEndian::read_u64(&self.data[i..]);
            i += 8;
            f(key, val, is_extra, del_lock, start_ts, commit_ts)
        }
    }

    // F: (key, start_ts, delete_lock)
    pub fn iterate_rollback<F>(&self, mut f: F)
    where
        F: FnMut(&[u8], u64, bool),
    {
        let mut i = HEADER_SIZE;
        while i < self.data.len() {
            let key_len = LittleEndian::read_u16(&self.data[i..]) as usize;
            i += 2;
            let key = &self.data[i..i + key_len];
            i += key_len;
            let start_ts = LittleEndian::read_u64(&self.data[i..]);
            i += 8;
            let del = self.data[i];
            i += 1;
            f(key, start_ts, del > 0)
        }
    }

    pub fn iterate_del_lock<F>(&self, mut f: F)
    where
        F: FnMut(&[u8]),
    {
        let mut i = HEADER_SIZE;
        while i < self.data.len() {
            let key_len = LittleEndian::read_u16(&self.data[i..]) as usize;
            i += 2;
            let key = &self.data[i..i + key_len];
            i += key_len;
            f(key)
        }
    }

    pub fn iterate_shared_lock_modifies<F>(&self, mut f: F)
    where
        F: FnMut(SharedLockModifyRef<'_>),
    {
        let mut data = &self.data[HEADER_SIZE..];
        while !data.is_empty() {
            let op: SharedLockModifyOp = data.get_u8().into();
            let (rest, modify) = match op {
                SharedLockModifyOp::WritePut => decode_write_payload(data),
                SharedLockModifyOp::LockPut => decode_lock_put_payload(data),
                SharedLockModifyOp::LockDelete => decode_lock_delete_payload(data),
            };
            data = rest;
            f(modify);
        }
    }

    pub fn get_shared_lock_modify(&self) -> SharedLockModifyRef<'_> {
        let (_, modify) = match self.get_type() {
            TYPE_SHARED_LOCK_WRITE_PUT => decode_write_payload(&self.data[HEADER_SIZE..]),
            TYPE_SHARED_LOCK_LOCK_PUT => decode_lock_put_payload(&self.data[HEADER_SIZE..]),
            TYPE_SHARED_LOCK_LOCK_DELETE => decode_lock_delete_payload(&self.data[HEADER_SIZE..]),
            tp => unreachable!("unexpected shared-lock modify log type: {:?}", tp),
        };
        modify
    }

    pub fn get_change_set(&self) -> Result<kvenginepb::ChangeSet> {
        let mut cs = kvenginepb::ChangeSet::new();
        cs.merge_from_bytes(&self.data[HEADER_SIZE..])?;
        Ok(cs)
    }

    pub fn iterate_resolve_lock(&self, mut f: impl FnMut(CustomRaftlogType, &[u8], u64, bool)) {
        self.iterate_resolve_lock_entries(|entry| match entry {
            ResolveLockLogEntry::Commit { key, commit_ts } => f(TYPE_COMMIT, key, commit_ts, true),
            ResolveLockLogEntry::Rollback {
                key,
                start_ts,
                delete_lock,
            } => f(TYPE_ROLLBACK, key, start_ts, delete_lock),
            ResolveLockLogEntry::SharedLockModify(_) => {
                unreachable!("shared-lock modify entries require iterate_resolve_lock_entries")
            }
        });
    }

    pub fn iterate_resolve_lock_entries<F>(&self, mut f: F)
    where
        F: FnMut(ResolveLockLogEntry<'_>),
    {
        let mut data = &self.data[HEADER_SIZE..];
        while !data.is_empty() {
            let tp = data.get_u8() as CustomRaftlogType;
            let (rest, entry) = match tp {
                TYPE_COMMIT => {
                    let (data, key) = decode_key(data);
                    let mut data = data;
                    let commit_ts = data.get_u64_le();
                    (data, ResolveLockLogEntry::Commit { key, commit_ts })
                }
                TYPE_ROLLBACK => {
                    let (data, key) = decode_key(data);
                    let mut data = data;
                    let start_ts = data.get_u64_le();
                    let del = data.get_u8() > 0;
                    (
                        data,
                        ResolveLockLogEntry::Rollback {
                            key,
                            start_ts,
                            delete_lock: del,
                        },
                    )
                }
                TYPE_SHARED_LOCK_WRITE_PUT => {
                    let (data, modify) = decode_write_payload(data);
                    (data, ResolveLockLogEntry::SharedLockModify(modify))
                }
                TYPE_SHARED_LOCK_LOCK_PUT => {
                    let (data, modify) = decode_lock_put_payload(data);
                    (data, ResolveLockLogEntry::SharedLockModify(modify))
                }
                TYPE_SHARED_LOCK_LOCK_DELETE => {
                    let (data, modify) = decode_lock_delete_payload(data);
                    (data, ResolveLockLogEntry::SharedLockModify(modify))
                }
                _ => unreachable!("unexpected custom raft log type: {:?}", tp),
            };
            data = rest;
            f(entry);
        }
    }

    pub(crate) fn get_switch_mem_table(&self) -> u64 {
        let mut bin = &self.data[HEADER_SIZE..];
        bin.get_u64_le()
    }

    pub fn get_txn_file_ref(&self) -> crate::Result<kvenginepb::TxnFileRef> {
        let mut txn_file_ref = kvenginepb::TxnFileRef::new();
        txn_file_ref.merge_from_bytes(&self.data[HEADER_SIZE..])?;
        Ok(txn_file_ref)
    }
}

pub struct CustomBuilder {
    buf: Vec<u8>,
    cnt: i32,
}

impl Default for CustomBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl CustomBuilder {
    pub fn new() -> Self {
        Self {
            buf: vec![0; HEADER_SIZE],
            cnt: 0,
        }
    }

    pub fn append_lock(&mut self, key: &[u8], val: &[u8]) {
        self.buf.put_u16_le(key.len() as u16);
        self.buf.extend_from_slice(key);
        self.buf.put_u32_le(val.len() as u32);
        self.buf.extend_from_slice(val);
        self.cnt += 1;
    }

    pub fn append_commit(&mut self, key: &[u8], commit_ts: u64) {
        self.buf.put_u16_le(key.len() as u16);
        self.buf.extend_from_slice(key);
        self.buf.put_u64_le(commit_ts);
        self.cnt += 1;
    }

    pub fn append_one_pc(
        &mut self,
        key: &[u8],
        val: &[u8],
        is_extra: bool,
        del_lock: bool,
        start_ts: u64,
        commit_ts: u64,
    ) {
        self.buf.put_u16_le(key.len() as u16);
        self.buf.extend_from_slice(key);
        self.buf.put_u32_le(val.len() as u32);
        self.buf.extend_from_slice(val);
        self.buf.put_u8(is_extra as u8);
        self.buf.put_u8(del_lock as u8);
        self.buf.put_u64_le(start_ts);
        self.buf.put_u64_le(commit_ts);
        self.cnt += 1;
    }

    pub fn append_rollback(&mut self, key: &[u8], start_ts: u64, delete_lock: bool) {
        self.buf.put_u16_le(key.len() as u16);
        self.buf.extend_from_slice(key);
        self.buf.put_u64_le(start_ts);
        self.buf.put_u8(delete_lock as u8);
        self.cnt += 1;
    }

    pub fn append_del_lock(&mut self, key: &[u8]) {
        self.buf.put_u16_le(key.len() as u16);
        self.buf.extend_from_slice(key);
        self.cnt += 1;
    }

    pub fn append_shared_lock_write_put(&mut self, key: &[u8], commit_ts: u64, val: &[u8]) {
        self.buf.put_u16_le(key.len() as u16);
        self.buf.extend_from_slice(key);
        self.buf.put_u64_le(commit_ts);
        self.buf.put_u32_le(val.len() as u32);
        self.buf.extend_from_slice(val);
        self.cnt += 1;
    }

    pub fn append_shared_lock_lock_put(&mut self, key: &[u8], val: &[u8]) {
        self.append_lock(key, val);
    }

    pub fn append_shared_lock_lock_delete(&mut self, key: &[u8]) {
        self.append_del_lock(key);
    }

    pub fn set_change_set(&mut self, cs: kvenginepb::ChangeSet) {
        assert_eq!(self.buf.len(), HEADER_SIZE);
        let data = cs.write_to_bytes().unwrap();
        self.buf.extend_from_slice(&data);
        self.set_type(TYPE_ENGINE_META);
    }

    pub fn set_switch_mem_table(&mut self, current_size: u64) {
        assert_eq!(self.buf.len(), HEADER_SIZE);
        self.buf.put_u64_le(current_size);
        self.set_type(TYPE_SWITCH_MEM_TABLE)
    }

    pub fn set_txn_file(&mut self, txn_file_ref: &kvenginepb::TxnFileRef) {
        assert_eq!(self.buf.len(), HEADER_SIZE);
        let data = txn_file_ref.write_to_bytes().unwrap();
        self.buf.extend_from_slice(&data);
        self.set_type(TYPE_TXN_FILE_REF);
    }

    pub fn set_type(&mut self, tp: CustomRaftlogType) {
        self.buf[0] = tp as u8;
    }

    pub fn get_type(&self) -> CustomRaftlogType {
        self.buf[0] as CustomRaftlogType
    }

    // Some custom logs may contains multiple types of logs, e.g., resolve-lock can
    // contain both commit and rollback. We use type to distinguish them.
    pub fn append_type(&mut self, tp: CustomRaftlogType) {
        self.buf.push(tp as u8);
    }

    fn append_shared_lock_modify_type(&mut self, op: u8) {
        self.buf.push(op);
    }

    pub fn append_shared_lock_modify_write_put(&mut self, key: &[u8], commit_ts: u64, val: &[u8]) {
        self.append_shared_lock_modify_type(SharedLockModifyOp::WritePut as u8);
        self.append_shared_lock_write_put(key, commit_ts, val);
    }

    pub fn append_shared_lock_modify_lock_put(&mut self, key: &[u8], val: &[u8]) {
        self.append_shared_lock_modify_type(SharedLockModifyOp::LockPut as u8);
        self.append_shared_lock_lock_put(key, val);
    }

    pub fn append_shared_lock_modify_lock_delete(&mut self, key: &[u8]) {
        self.append_shared_lock_modify_type(SharedLockModifyOp::LockDelete as u8);
        self.append_shared_lock_lock_delete(key);
    }

    pub fn build(&mut self) -> CustomRequest {
        let mut req = CustomRequest::default();
        let buf = mem::take(&mut self.buf);
        req.set_data(buf);
        req
    }

    pub fn len(&self) -> usize {
        self.cnt as usize
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

pub fn is_engine_meta_log(data: &[u8]) -> bool {
    data[0] == TYPE_ENGINE_META
}

pub fn is_txn_file_ref(data: &[u8]) -> bool {
    data[0] == TYPE_TXN_FILE_REF
}

#[test]
fn test_custom_log() {
    let mut builder = CustomBuilder::new();
    builder.set_switch_mem_table(2022);
    let req = builder.build();
    let cl = CustomRaftLog::new_from_data(req.get_data());
    assert_eq!(cl.get_type(), TYPE_SWITCH_MEM_TABLE);
    assert_eq!(cl.get_switch_mem_table(), 2022);
}

#[test]
fn test_shared_lock_type_numbers() {
    assert_eq!(TYPE_TRIGGER_MAJOR_COMPACTION, 11);
    assert_eq!(TYPE_TXN_FILE_REF, 12);
    assert_eq!(TYPE_SHARED_LOCK_WRITE_PUT, 13);
    assert_eq!(TYPE_SHARED_LOCK_LOCK_PUT, 14);
    assert_eq!(TYPE_SHARED_LOCK_LOCK_DELETE, 15);
    assert_eq!(TYPE_SHARED_LOCK_MODIFIES, 16);
}

#[test]
fn test_shared_lock_modifies_log() {
    #[derive(Debug, PartialEq, Eq)]
    enum OwnedSharedLockModify {
        WritePut {
            key: Vec<u8>,
            commit_ts: u64,
            value: Vec<u8>,
        },
        LockPut {
            key: Vec<u8>,
            value: Vec<u8>,
        },
        LockDelete {
            key: Vec<u8>,
        },
    }

    let mut builder = CustomBuilder::new();
    builder.set_type(TYPE_SHARED_LOCK_MODIFIES);
    builder.append_shared_lock_modify_write_put(b"k1", 42, b"write");
    builder.append_shared_lock_modify_lock_put(b"k2", b"lock");
    builder.append_shared_lock_modify_lock_delete(b"k3");

    let req = builder.build();
    let cl = CustomRaftLog::new_from_data(req.get_data());
    assert_eq!(cl.get_type(), TYPE_SHARED_LOCK_MODIFIES);

    let mut modifies = vec![];
    cl.iterate_shared_lock_modifies(|modify| {
        modifies.push(match modify {
            SharedLockModifyRef::WritePut {
                key,
                commit_ts,
                value,
            } => OwnedSharedLockModify::WritePut {
                key: key.to_vec(),
                commit_ts,
                value: value.to_vec(),
            },
            SharedLockModifyRef::LockPut { key, value } => OwnedSharedLockModify::LockPut {
                key: key.to_vec(),
                value: value.to_vec(),
            },
            SharedLockModifyRef::LockDelete { key } => {
                OwnedSharedLockModify::LockDelete { key: key.to_vec() }
            }
        });
    });
    assert_eq!(
        modifies,
        vec![
            OwnedSharedLockModify::WritePut {
                key: b"k1".to_vec(),
                commit_ts: 42,
                value: b"write".to_vec(),
            },
            OwnedSharedLockModify::LockPut {
                key: b"k2".to_vec(),
                value: b"lock".to_vec(),
            },
            OwnedSharedLockModify::LockDelete {
                key: b"k3".to_vec(),
            },
        ]
    );
}

#[test]
fn test_resolve_lock_shared_lock_entries() {
    let mut builder = CustomBuilder::new();
    builder.set_type(TYPE_RESOLVE_LOCK);
    builder.append_type(TYPE_COMMIT);
    builder.append_commit(b"k1", 50);
    builder.append_type(TYPE_SHARED_LOCK_WRITE_PUT);
    builder.append_shared_lock_write_put(b"k2", 60, b"write");
    builder.append_type(TYPE_SHARED_LOCK_LOCK_DELETE);
    builder.append_shared_lock_lock_delete(b"k3");

    let req = builder.build();
    let cl = CustomRaftLog::new_from_data(req.get_data());

    let mut entries = vec![];
    cl.iterate_resolve_lock_entries(|entry| {
        entries.push(match entry {
            ResolveLockLogEntry::Commit { key, commit_ts } => {
                (TYPE_COMMIT, key.to_vec(), commit_ts, Vec::new())
            }
            ResolveLockLogEntry::Rollback { .. } => unreachable!("unexpected rollback"),
            ResolveLockLogEntry::SharedLockModify(SharedLockModifyRef::WritePut {
                key,
                commit_ts,
                value,
            }) => (
                TYPE_SHARED_LOCK_WRITE_PUT,
                key.to_vec(),
                commit_ts,
                value.to_vec(),
            ),
            ResolveLockLogEntry::SharedLockModify(SharedLockModifyRef::LockDelete { key }) => {
                (TYPE_SHARED_LOCK_LOCK_DELETE, key.to_vec(), 0, Vec::new())
            }
            ResolveLockLogEntry::SharedLockModify(SharedLockModifyRef::LockPut { .. }) => {
                unreachable!("unexpected lock put")
            }
        });
    });

    assert_eq!(
        entries,
        vec![
            (TYPE_COMMIT, b"k1".to_vec(), 50, Vec::new()),
            (
                TYPE_SHARED_LOCK_WRITE_PUT,
                b"k2".to_vec(),
                60,
                b"write".to_vec(),
            ),
            (TYPE_SHARED_LOCK_LOCK_DELETE, b"k3".to_vec(), 0, Vec::new(),),
        ]
    );
}
