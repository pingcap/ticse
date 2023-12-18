// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;

use kvengine::{
    table::txn_file::{HashIndex, TxnFileId},
    txn_file_manager::TxnFileManager,
};
use kvenginepb::TxnFileRef;
use tikv_kv::{Snapshot, WriteData};
use txn_types::{LockType, TimeStamp, TxnExtra};

use crate::storage::{
    lock_manager::LockManager,
    mvcc::MvccTxn,
    txn::{
        commands::{
            CommandExt, ReleasedLocks, ResponsePolicy, WriteCommand, WriteContext, WriteResult,
        },
        Command, Lock,
    },
    ProcessResult,
};

pub struct TxnFileCommand {
    pub txn_file_ref: TxnFileRef,
    pub lock_prefix: Option<txn_types::Lock>,
    pub txn_hash_indexes: Arc<Vec<HashIndex>>,
    pub inner_cmd: Box<Command>,
}

impl TxnFileCommand {
    ///   Return a  `TypedCommand`  that encapsulates the result of executing
    /// this command.
    pub fn new(
        inner_cmd: Command,
        txn_file_ref: TxnFileRef,
        txn_hash_indexes: Arc<Vec<HashIndex>>,
    ) -> Command {
        let lock_prefix = if txn_file_ref.lock_val_prefix.is_empty() {
            None
        } else {
            Some(txn_types::Lock::parse(&txn_file_ref.lock_val_prefix).unwrap())
        };
        Command::TxnFile(TxnFileCommand {
            inner_cmd: Box::new(inner_cmd),
            txn_file_ref,
            lock_prefix,
            txn_hash_indexes,
        })
    }

    fn try_build_txn_file_ref(cmd: &Command) -> Option<TxnFileRef> {
        match cmd {
            Command::Prewrite(_) => {}
            Command::PrewritePessimistic(req) => {
                if !req.txn_file_chunks.is_empty() {
                    let mut lock = txn_types::Lock::new(
                        LockType::Put,
                        req.primary.clone(),
                        req.start_ts,
                        req.lock_ttl,
                        None,
                        req.for_update_ts,
                        req.txn_size,
                        req.min_commit_ts,
                    );
                    lock.is_txn_file = true;
                    let lock_prefix = lock.to_bytes();
                    let mut txn_file_ref = TxnFileRef::new();
                    txn_file_ref.set_lock_val_prefix(lock_prefix);
                    txn_file_ref.set_shard_ver(req.get_ctx().get_region_epoch().get_version());
                    txn_file_ref.set_start_ts(req.start_ts.into_inner());
                    txn_file_ref.set_chunk_ids(req.txn_file_chunks.clone());
                    return Some(txn_file_ref);
                }
            }
            Command::AcquirePessimisticLock(req) => {
                if !req.txn_file_chunks.is_empty() {
                    let mut lock = txn_types::Lock::new(
                        LockType::Put,
                        req.primary.clone(),
                        req.start_ts,
                        req.lock_ttl,
                        None,
                        req.for_update_ts,
                        0,
                        req.min_commit_ts,
                    );
                    lock.is_txn_file = true;
                    let lock_prefix = lock.to_bytes();
                    let mut txn_file_ref = TxnFileRef::new();
                    txn_file_ref.set_lock_val_prefix(lock_prefix);
                    txn_file_ref.set_shard_ver(req.get_ctx().get_region_epoch().get_version());
                    txn_file_ref.set_start_ts(req.start_ts.into_inner());
                    txn_file_ref.set_chunk_ids(req.txn_file_chunks.clone());
                    return Some(txn_file_ref);
                }
            }
            Command::AcquirePessimisticLockResumed(_) => {}
            Command::Commit(_) => {}
            Command::Cleanup(_) => {}
            Command::Rollback(_) => {}
            Command::PessimisticRollback(_) => {}
            Command::TxnHeartBeat(_) => {}
            Command::CheckTxnStatus(_) => {}
            Command::CheckSecondaryLocks(_) => {}
            Command::ResolveLockReadPhase(_) => {}
            Command::ResolveLock(_) => {}
            Command::ResolveLockLite(_) => {}
            Command::Pause(_) => {}
            Command::MvccByKey(_) => {}
            Command::MvccByStartTs(_) => {}
            Command::RawCompareAndSwap(_) => {}
            Command::RawAtomicStore(_) => {}
            Command::FlashbackToVersionReadPhase(_) => {}
            Command::FlashbackToVersion(_) => {}
            Command::TxnFile(_) => {}
        }
        None
    }

    pub fn try_from(cmd: Command, txn_file_manager: &TxnFileManager) -> Command {
        if let Some(txn_file_ref) = Self::try_build_txn_file_ref(&cmd) {
            let mut txn_hash_indexes = vec![];
            let start_ts = txn_file_ref.start_ts;
            for &chunk_id in &txn_file_ref.chunk_ids {
                let txn_file_id = TxnFileId::new(start_ts, chunk_id);
                let bytes = txn_file_manager.get(txn_file_id).unwrap();
                let hash_index = HashIndex::from_txn_file_data(bytes);
                txn_hash_indexes.push(hash_index);
            }
            return Self::new(cmd, txn_file_ref, Arc::new(txn_hash_indexes));
        }
        cmd
    }
}

impl CommandExt for TxnFileCommand {
    fn get_ctx(&self) -> &crate::storage::Context {
        self.inner_cmd.ctx()
    }
    fn get_ctx_mut(&mut self) -> &mut crate::storage::Context {
        self.inner_cmd.ctx_mut()
    }
    fn deadline(&self) -> ::tikv_util::deadline::Deadline {
        self.inner_cmd.deadline()
    }
    tag!(txn_file);

    fn ts(&self) -> TimeStamp {
        TimeStamp::new(self.txn_file_ref.start_ts)
    }

    fn write_bytes(&self) -> usize {
        self.txn_hash_indexes.len() * 64 * 1024 * 1024
    }

    fn gen_lock(&self) -> Lock {
        Lock {
            required_hashes: vec![],
            owned_count: 0,
            region_id: self.inner_cmd.ctx().region_id,
            start_ts: self.txn_file_ref.start_ts,
            checked_txn_cid: 0,
            txn_file_hashes: Some(self.txn_hash_indexes.clone()),
            initialized: false,
        }
    }
}

#[allow(unused)]
impl<S: Snapshot, L: LockManager> WriteCommand<S, L> for TxnFileCommand {
    fn process_write(
        self,
        snapshot: S,
        context: WriteContext<'_, L>,
    ) -> crate::storage::txn::Result<WriteResult> {
        let txn = MvccTxn::new(self.ts(), context.concurrency_manager);
        // TODO: implement process write.
        match *self.inner_cmd {
            Command::PrewritePessimistic(_) => {}
            Command::AcquirePessimisticLock(_) => {}
            Command::Commit(_) => {}
            Command::Rollback(_) => {}
            Command::PessimisticRollback(_) => {}
            Command::TxnHeartBeat(_) => {}
            Command::CheckTxnStatus(_) => {}
            Command::ResolveLockLite(_) => {}
            _ => unreachable!(),
        }
        let write_data = WriteData::new(txn.into_modifies(), TxnExtra::default());
        let result = WriteResult {
            ctx: self.get_ctx().clone(),
            to_be_write: write_data,
            rows: 0,
            pr: ProcessResult::TxnFileResult,
            lock_info: vec![],
            released_locks: ReleasedLocks::new(),
            lock_guards: vec![],
            response_policy: ResponsePolicy::OnApplied,
        };
        Ok(result)
    }
}

impl std::fmt::Display for TxnFileCommand {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "kv::command::txn_file {:?} {:?}",
            self.txn_file_ref,
            self.inner_cmd.to_string(),
        )
    }
}

impl std::fmt::Debug for TxnFileCommand {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self)
    }
}
