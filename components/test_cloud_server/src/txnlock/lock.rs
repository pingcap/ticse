// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use kvproto::kvrpcpb;

#[derive(Debug)]
pub struct Lock {
    pub key: Vec<u8>,
    pub primary: Vec<u8>,
    pub txn_id: u64,
    pub ttl: u64,
    pub txn_size: u64,
    pub lock_type: kvrpcpb::Op,
    pub use_async_commit: bool,
    pub lock_for_update_ts: u64,
    pub min_commit_ts: u64,
}

impl From<kvrpcpb::LockInfo> for Lock {
    fn from(mut lock_info: kvrpcpb::LockInfo) -> Self {
        Self {
            key: lock_info.take_key(),
            primary: lock_info.take_primary_lock(),
            txn_id: lock_info.get_lock_version(),
            ttl: lock_info.get_lock_ttl(),
            txn_size: lock_info.get_txn_size(),
            lock_type: lock_info.get_lock_type(),
            use_async_commit: lock_info.get_use_async_commit(),
            lock_for_update_ts: lock_info.get_lock_for_update_ts(),
            min_commit_ts: lock_info.get_min_commit_ts(),
        }
    }
}
