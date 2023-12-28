// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;

use bytes::Bytes;
use kvengine::{
    table::txn_file::{TxnCtx, TxnFile, TxnFileId},
    SnapAccess, UserMeta, LOCK_CF,
};
use kvenginepb::TxnFileRef;
use kvproto::kvrpcpb::Context;
use tikv_kv::{Snapshot, WriteData};
use txn_types::{Key, LockType, TimeStamp, WriteType};

use crate::storage::{
    lock_manager::LockManager,
    mvcc::{CloudReader, ErrorInner, TxnCommitRecord},
    txn::{
        commands::{
            AcquirePessimisticLock, CommandExt, PrewritePessimistic, ReleasedLocks, ResponsePolicy,
            WriteCommand, WriteContext, WriteResult,
        },
        Command, Lock,
    },
    types, PessimisticLockKeyResult, PessimisticLockResults, ProcessResult, TxnStatus,
};

pub struct TxnFileCommand {
    pub txn_file_ref: TxnFileRef,
    modified: bool,
    pub lock_prefix: Option<txn_types::Lock>,
    pub txn_files: Arc<Vec<TxnFile>>,
    pub inner_cmd: Box<Command>,
}

impl TxnFileCommand {
    ///   Return a  `TypedCommand`  that encapsulates the result of executing
    /// this command.
    pub fn new(
        inner_cmd: Command,
        txn_file_ref: TxnFileRef,
        txn_files: Arc<Vec<TxnFile>>,
    ) -> Command {
        let lock_prefix = if txn_file_ref.lock_val_prefix.is_empty() {
            None
        } else {
            Some(txn_types::Lock::parse(&txn_file_ref.lock_val_prefix).unwrap())
        };
        info!(
            "new txn file command {:?}, lock {:?}",
            txn_file_ref, lock_prefix
        );
        Command::TxnFile(TxnFileCommand {
            inner_cmd: Box::new(inner_cmd),
            modified: false,
            txn_file_ref,
            lock_prefix,
            txn_files,
        })
    }

    fn build_pessimistic_lock_txn_file_ref(req: &AcquirePessimisticLock) -> TxnFileRef {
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
        txn_file_ref
    }

    fn build_prewrite_txn_file_ref(req: &PrewritePessimistic) -> TxnFileRef {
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
        txn_file_ref
    }

    fn try_build_txn_file_ref(cmd: &Command, engine: &kvengine::Engine) -> Option<TxnFileRef> {
        match cmd {
            Command::AcquirePessimisticLock(req) => {
                if !req.txn_file_chunks.is_empty() {
                    return Some(Self::build_pessimistic_lock_txn_file_ref(req));
                }
            }
            Command::PrewritePessimistic(req) => {
                if !req.txn_file_chunks.is_empty() {
                    return Some(Self::build_prewrite_txn_file_ref(req));
                }
            }
            Command::Commit(req) => {
                if req.is_txn_file {
                    let mut txn_file_ref = TxnFileRef::new();
                    let user_meta =
                        UserMeta::new(req.lock_ts.into_inner(), req.commit_ts.into_inner());
                    txn_file_ref.set_user_meta(user_meta.to_array().to_vec());
                    txn_file_ref.set_shard_ver(req.get_ctx().get_region_epoch().get_version());
                    txn_file_ref.set_start_ts(user_meta.start_ts);
                    let chunk_ids =
                        Self::get_region_txn_file_chunks(engine, req.get_ctx(), user_meta.start_ts);
                    txn_file_ref.set_chunk_ids(chunk_ids);
                    return Some(txn_file_ref);
                }
            }
            Command::Rollback(req) => {
                if req.is_txn_file {
                    let mut txn_file_ref = TxnFileRef::new();
                    let user_meta = UserMeta::new(req.start_ts.into_inner(), 0);
                    txn_file_ref.set_user_meta(user_meta.to_array().to_vec());
                    txn_file_ref.set_shard_ver(req.get_ctx().get_region_epoch().get_version());
                    txn_file_ref.set_start_ts(user_meta.start_ts);
                    let chunk_ids =
                        Self::get_region_txn_file_chunks(engine, req.get_ctx(), user_meta.start_ts);
                    txn_file_ref.set_chunk_ids(chunk_ids);
                    return Some(txn_file_ref);
                }
            }
            Command::TxnHeartBeat(req) => {
                if req.is_txn_file {
                    let mut txn_file_ref = TxnFileRef::new();
                    txn_file_ref.set_shard_ver(req.get_ctx().get_region_epoch().get_version());
                    txn_file_ref.set_start_ts(req.start_ts.into_inner());
                    // lock_prefix will be set on process_write.
                    let chunk_ids = Self::get_region_txn_file_chunks(
                        engine,
                        req.get_ctx(),
                        req.start_ts.into_inner(),
                    );
                    txn_file_ref.set_chunk_ids(chunk_ids);
                    return Some(txn_file_ref);
                }
            }
            Command::CheckTxnStatus(req) => {
                if req.is_txn_file {
                    let mut txn_file_ref = TxnFileRef::new();
                    txn_file_ref.set_shard_ver(req.get_ctx().get_region_epoch().get_version());
                    txn_file_ref.set_start_ts(req.ts().into_inner());
                    // lock_prefix will be set on process_write.
                    let chunk_ids = Self::get_region_txn_file_chunks(
                        engine,
                        req.get_ctx(),
                        req.ts().into_inner(),
                    );
                    txn_file_ref.set_chunk_ids(chunk_ids);
                    return Some(txn_file_ref);
                }
            }
            Command::ResolveLockLite(req) => {
                if req.is_txn_file {
                    let mut txn_file_ref = TxnFileRef::new();
                    txn_file_ref.set_shard_ver(req.get_ctx().get_region_epoch().get_version());
                    txn_file_ref.set_start_ts(req.ts().into_inner());
                    let user_meta =
                        UserMeta::new(req.start_ts.into_inner(), req.commit_ts.into_inner());
                    txn_file_ref.set_user_meta(user_meta.to_array().to_vec());
                    let chunk_ids = Self::get_region_txn_file_chunks(
                        engine,
                        req.get_ctx(),
                        req.ts().into_inner(),
                    );
                    txn_file_ref.set_chunk_ids(chunk_ids);
                    return Some(txn_file_ref);
                }
            }
            Command::AcquirePessimisticLockResumed(_) => {}
            Command::Prewrite(_) => {}
            Command::PessimisticRollback(_) => {}
            Command::ResolveLock(_) => {}
            Command::Cleanup(_) => {}
            Command::CheckSecondaryLocks(_) => {}
            Command::ResolveLockReadPhase(_) => {}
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

    pub fn try_from(cmd: Command, engine: &kvengine::Engine) -> Command {
        if let Some(txn_file_ref) = Self::try_build_txn_file_ref(&cmd, engine) {
            let txn_file_manager = engine.get_txn_file_manager();
            let mut txn_files = vec![];
            let start_ts = txn_file_ref.start_ts;
            let user_meta = Bytes::copy_from_slice(&txn_file_ref.user_meta);
            let lock_val_prefix = Bytes::copy_from_slice(&txn_file_ref.lock_val_prefix);
            let txn_ctx = TxnCtx::new(user_meta, lock_val_prefix, 0, txn_file_ref.shard_ver);
            for &chunk_id in &txn_file_ref.chunk_ids {
                let txn_file_id = TxnFileId::new(start_ts, chunk_id);
                txn_file_manager.prepare(txn_file_id).unwrap();
                let bytes = txn_file_manager.get(txn_file_id).unwrap();
                let txn_file = TxnFile::new(txn_file_id, bytes, txn_ctx.clone());
                txn_files.push(txn_file);
            }
            return Self::new(cmd, txn_file_ref, Arc::new(txn_files));
        }
        cmd
    }

    // if the txn file chunks not found, it's ok that we
    fn get_region_txn_file_chunks(
        engine: &kvengine::Engine,
        ctx: &Context,
        start_ts: u64,
    ) -> Vec<u32> {
        let region_id = ctx.get_region_id();
        let snap = engine.get_snap_access(region_id);
        if snap.is_none() {
            return vec![];
        }
        snap.unwrap().get_txn_file_chunk_ids(start_ts)
    }

    fn get_conflict_lock(&self, snap_access: &SnapAccess) -> Option<(Vec<u8>, txn_types::Lock)> {
        for txn_file in self.txn_files.iter() {
            if let Some((key, conflict_lock)) = snap_access.get_txn_file_conflict_lock(txn_file) {
                return Some((key, conflict_lock));
            }
        }
        None
    }

    fn get_conflict_write(&self, snap_access: &SnapAccess) -> Option<(Vec<u8>, UserMeta)> {
        for txn_file in self.txn_files.iter() {
            if let Some((key, um)) = snap_access.get_txn_file_conflict_write(txn_file) {
                return Some((key, um));
            }
        }
        None
    }

    fn process_pessimistic_lock(
        &mut self,
        snap_access: &SnapAccess,
    ) -> crate::storage::mvcc::Result<ProcessResult> {
        let lock_prefix = self.lock_prefix.as_ref().unwrap();
        if let Some((key, conflict_lock)) = self.get_conflict_lock(snap_access) {
            if conflict_lock.ts != lock_prefix.ts {
                return Err(ErrorInner::KeyIsLocked(conflict_lock.into_lock_info(key)).into());
            }
            if !conflict_lock.is_pessimistic_lock() {
                return Err(ErrorInner::LockTypeNotMatch {
                    start_ts: lock_prefix.ts,
                    key,
                    pessimistic: false,
                }
                .into());
            }
            // already locked, do not modify.
        } else {
            self.modified = true;
        }
        if let Some((key, conflict_um)) = self.get_conflict_write(snap_access) {
            let lock = self.lock_prefix.as_ref().unwrap();
            return Err(ErrorInner::WriteConflict {
                start_ts: self.ts(),
                conflict_start_ts: conflict_um.start_ts.into(),
                conflict_commit_ts: conflict_um.commit_ts.into(),
                key,
                primary: lock.primary.clone(),
                reason: Default::default(),
            }
            .into());
        }
        let mut results = PessimisticLockResults::with_capacity(1);
        results.push(PessimisticLockKeyResult::Empty);
        Ok(ProcessResult::PessimisticLockRes { res: Ok(results) })
    }

    fn process_prewrite(
        &mut self,
        snap_access: &SnapAccess,
    ) -> crate::storage::mvcc::Result<ProcessResult> {
        if let Some((key, conflict_lock)) = self.get_conflict_lock(snap_access) {
            if conflict_lock.ts == self.ts() {
                if conflict_lock.is_pessimistic_lock() {
                    self.modified = true;
                } else {
                    // already prewrite, do not modify.
                }
                return Ok(ProcessResult::PrewriteResult {
                    result: types::PrewriteResult {
                        locks: vec![],
                        min_commit_ts: Default::default(),
                        one_pc_commit_ts: Default::default(),
                    },
                });
            }
            if !conflict_lock.is_pessimistic_lock() {
                return Err(ErrorInner::LockTypeNotMatch {
                    start_ts: self.ts(),
                    key,
                    pessimistic: true,
                }
                .into());
            }
        }
        Err(ErrorInner::PessimisticLockNotFound {
            start_ts: self.ts(),
            key: vec![],
        }
        .into())
    }

    fn process_commit(
        &mut self,
        snap_access: &SnapAccess,
        commit_ts: TimeStamp,
    ) -> crate::storage::mvcc::Result<ProcessResult> {
        if let Some((key, conflict_lock)) = self.get_conflict_lock(snap_access) {
            if conflict_lock.ts != self.ts() {
                return Err(ErrorInner::TxnLockNotFound {
                    start_ts: self.ts(),
                    commit_ts,
                    key,
                }
                .into());
            }
            if conflict_lock.is_pessimistic_lock() {
                return Err(ErrorInner::LockTypeNotMatch {
                    start_ts: self.ts(),
                    key,
                    pessimistic: true,
                }
                .into());
            }
            self.modified = true;
            return Ok(ProcessResult::TxnStatus {
                txn_status: TxnStatus::committed(commit_ts),
            });
        }
        if let Some((_, user_meta)) = self.get_conflict_write(snap_access) {
            if user_meta.start_ts == self.txn_file_ref.start_ts {
                return Ok(ProcessResult::TxnStatus {
                    txn_status: TxnStatus::committed(commit_ts),
                });
            }
        }
        Err(ErrorInner::TxnLockNotFound {
            start_ts: self.ts(),
            commit_ts,
            key: vec![],
        }
        .into())
    }

    fn process_rollback(
        &mut self,
        snap_access: &SnapAccess,
    ) -> crate::storage::mvcc::Result<ProcessResult> {
        if snap_access
            .get_txn_file_lock_prefix(self.txn_file_ref.start_ts)
            .is_none()
        {
            return Err(ErrorInner::TxnLockNotFound {
                start_ts: self.txn_file_ref.start_ts.into(),
                commit_ts: Default::default(),
                key: vec![],
            }
            .into());
        }
        self.modified = true;
        Ok(ProcessResult::Res)
    }

    fn process_check_txn_status(
        &mut self,
        snap_access: &SnapAccess,
        primary_key: Key,
        current_ts: TimeStamp,
        caller_start_ts: TimeStamp,
    ) -> crate::storage::mvcc::Result<ProcessResult> {
        let mut reader = CloudReader::new(snap_access.clone(), true);
        if let Some(lock) = reader.load_lock(&primary_key).unwrap() {
            if lock.ts == self.txn_file_ref.start_ts.into() {
                return self.process_check_txn_status_lock_exists(
                    lock,
                    current_ts,
                    caller_start_ts,
                );
            }
        }
        self.process_check_txn_status_missing_lock(&mut reader, primary_key)
    }

    fn process_check_txn_status_lock_exists(
        &mut self,
        mut lock: txn_types::Lock,
        current_ts: TimeStamp,
        caller_start_ts: TimeStamp,
    ) -> crate::storage::mvcc::Result<ProcessResult> {
        let txn_status = if lock.ts.physical() + lock.ttl < current_ts.physical() {
            // rollback.
            let user_meta = UserMeta::new(self.txn_file_ref.start_ts, 0);
            self.txn_file_ref
                .set_user_meta(user_meta.to_array().to_vec());
            self.txn_file_ref.set_lock_val_prefix(vec![]);
            self.modified = true;
            TxnStatus::TtlExpire
        } else {
            // If lock.min_commit_ts is 0, it's not a large transaction and we can't push
            // forward its min_commit_ts otherwise the transaction can't be committed by
            // old version TiDB during rolling update.
            if !lock.min_commit_ts.is_zero()
                && !caller_start_ts.is_max()
                // Push forward the min_commit_ts so that reading won't be blocked by locks.
                && caller_start_ts >= lock.min_commit_ts
            {
                lock.min_commit_ts = caller_start_ts.next();

                if lock.min_commit_ts < current_ts {
                    lock.min_commit_ts = current_ts;
                    lock.short_value = None;
                    self.txn_file_ref.set_lock_val_prefix(lock.to_bytes());
                    self.modified = true;
                }
            }

            // As long as the primary lock's min_commit_ts > caller_start_ts, locks belong
            // to the same transaction can't block reading. Return MinCommitTsPushed
            // result to the client to let it bypass locks.
            let min_commit_ts_pushed = (!caller_start_ts.is_zero() && lock.min_commit_ts > caller_start_ts)
                // If the caller_start_ts is max, it's a point get in the autocommit transaction.
                // We don't push forward lock's min_commit_ts and the point get can ignore the lock
                // next time because it's not committed yet.
                || caller_start_ts.is_max();

            TxnStatus::uncommitted(lock, min_commit_ts_pushed)
        };
        Ok(ProcessResult::TxnStatus { txn_status })
    }

    fn process_check_txn_status_missing_lock(
        &mut self,
        reader: &mut CloudReader,
        primary_key: Key,
    ) -> crate::storage::mvcc::Result<ProcessResult> {
        let txn_status =
            match reader.get_txn_commit_record(&primary_key, self.txn_file_ref.start_ts.into())? {
                TxnCommitRecord::SingleRecord { commit_ts, write } => {
                    if write.write_type == WriteType::Rollback {
                        TxnStatus::RolledBack
                    } else {
                        TxnStatus::committed(commit_ts)
                    }
                }
                TxnCommitRecord::None { .. } => TxnStatus::LockNotExist,
                _ => unreachable!(),
            };
        Ok(ProcessResult::TxnStatus { txn_status })
    }

    fn process_txn_heartbeat(
        &mut self,
        snap_access: &SnapAccess,
        primary_key: Vec<u8>,
        advise_ttl: u64,
    ) -> crate::storage::mvcc::Result<ProcessResult> {
        let item = snap_access.get(LOCK_CF, &primary_key, 0);
        let start_ts = TimeStamp::new(self.txn_file_ref.start_ts);
        if item.is_value_empty() {
            return Err(ErrorInner::TxnNotFound {
                start_ts,
                key: primary_key,
            }
            .into());
        }
        let mut lock = txn_types::Lock::parse(item.get_value()).unwrap();
        if lock.ts != start_ts {
            return Err(ErrorInner::TxnNotFound {
                start_ts,
                key: primary_key,
            }
            .into());
        }
        if lock.ttl < advise_ttl {
            lock.ttl = advise_ttl;
            lock.short_value = None;
            self.txn_file_ref.set_lock_val_prefix(lock.to_bytes());
            self.modified = true;
        }
        Ok(ProcessResult::TxnStatus {
            txn_status: TxnStatus::uncommitted(lock, false),
        })
    }

    fn process_resolve_lock(
        &mut self,
        snap_access: &SnapAccess,
        commit_ts: TimeStamp,
    ) -> crate::storage::mvcc::Result<ProcessResult> {
        if commit_ts.is_zero() {
            return self.process_rollback(snap_access);
        }
        self.process_commit(snap_access, commit_ts)?;
        Ok(ProcessResult::Res)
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
        self.txn_files.len() * 64 * 1024 * 1024
    }

    fn gen_lock(&self) -> Lock {
        Lock {
            required_hashes: vec![],
            owned_count: 0,
            region_id: self.inner_cmd.ctx().region_id,
            start_ts: self.txn_file_ref.start_ts,
            checked_txn_cid: 0,
            txn_files: Some(self.txn_files.clone()),
            initialized: false,
        }
    }
}

#[allow(unused)]
impl<S: Snapshot, L: LockManager> WriteCommand<S, L> for TxnFileCommand {
    fn process_write(
        mut self,
        snapshot: S,
        context: WriteContext<'_, L>,
    ) -> crate::storage::txn::Result<WriteResult> {
        let snap = snapshot.get_kvengine_snap().unwrap();
        let modified = false;
        let pr = match &*self.inner_cmd {
            Command::PrewritePessimistic(_) => self.process_prewrite(snap)?,
            Command::AcquirePessimisticLock(_) => self.process_pessimistic_lock(snap)?,
            Command::Commit(commit) => self.process_commit(snap, commit.commit_ts)?,
            Command::Rollback(_) => self.process_rollback(snap)?,
            Command::TxnHeartBeat(txn_heartbeat) => {
                let primary_key = txn_heartbeat.primary_key.to_raw().unwrap();
                self.process_txn_heartbeat(snap, primary_key, txn_heartbeat.advise_ttl)?
            }
            Command::CheckTxnStatus(check_txn_status) => {
                let primary_key = check_txn_status.primary_key.clone();
                self.process_check_txn_status(
                    snap,
                    primary_key,
                    check_txn_status.current_ts,
                    check_txn_status.caller_start_ts,
                )?
            }
            Command::ResolveLockLite(resolve) => {
                self.process_resolve_lock(snap, resolve.commit_ts)?
            }
            _ => {
                return Err(box_err!("unsupported txn file command"));
            }
        };
        let mut write_data = WriteData::default();
        if self.modified {
            write_data.txn_file = Some(self.txn_file_ref.clone());
        }
        let result = WriteResult {
            ctx: self.get_ctx().clone(),
            to_be_write: write_data,
            rows: 1,
            pr,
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
