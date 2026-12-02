// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.
use std::ops::Deref;

use api_version::ApiV2;
use kvengine::{
    table::{InnerKey, SkipOpTxnFileIterator, TxnFile, TxnFileIterator, OP_LOCK},
    Iterator, UserMeta,
};
use kvenginepb::TxnFileRef;
use kvproto::raft_serverpb::RaftTruncatedState;
use raftstore::{
    coprocessor::ObserverContext,
    store::peer_storage::{get_keyspace_id, get_region_encryption_key, get_region_range},
};
use txn_types::TimeStamp;

use crate::core::{common::*, ProxyForwarder};

const SHARED_LOCK_FLAG: u8 = b'H';

fn is_shared_lock_value(lock_bin: &[u8]) -> bool {
    lock_bin.first().copied() == Some(SHARED_LOCK_FLAG)
}

fn push_write_put(write_cmds: &mut Vec<WriteCmd>, raw_key: &[u8], commit_ts: u64, value: &[u8]) {
    let write_key = Key::from_raw(raw_key)
        .append_ts(commit_ts.into())
        .into_encoded();
    write_cmds.push(WriteCmd::new(
        write_key,
        value.to_vec(),
        WriteCmdType::Put,
        ColumnFamilyType::Write,
    ));
}

fn push_lock_put(write_cmds: &mut Vec<WriteCmd>, raw_key: &[u8], value: &[u8]) {
    write_cmds.push(WriteCmd::new(
        Key::from_raw(raw_key).into_encoded(),
        value.to_vec(),
        WriteCmdType::Put,
        ColumnFamilyType::Lock,
    ));
}

fn push_lock_delete(write_cmds: &mut Vec<WriteCmd>, lock_key: Key) {
    write_cmds.push(WriteCmd::new(
        lock_key.into_encoded(),
        vec![],
        WriteCmdType::Del,
        ColumnFamilyType::Lock,
    ));
}

fn apply_one_pc_log(log: &rlog::CustomRaftLog<'_>, write_cmds: &mut Vec<WriteCmd>) {
    log.iterate_one_pc(|key, value, is_extra, del_lock, start_ts, commit_ts| {
        // Extra CF records carry transaction status. Lock CF deletes still
        // need to be forwarded for the same key.
        if !is_extra {
            let write_key = Key::from_raw(key)
                .append_ts(commit_ts.into())
                .into_encoded();
            let write_type = if value.is_empty() {
                txn_types::WriteType::Delete
            } else {
                txn_types::WriteType::Put
            };
            let write = txn_types::Write::new(write_type, start_ts.into(), Some(value.to_vec()));
            let write_val = write.as_ref().to_bytes();
            write_cmds.push(WriteCmd::new(
                write_key,
                write_val,
                WriteCmdType::Put,
                ColumnFamilyType::Write,
            ));
        }
        if del_lock {
            push_lock_delete(write_cmds, Key::from_raw(key));
        }
    });
}

#[derive(Debug, PartialEq, Eq)]
enum SharedLockModifyAction<'a> {
    ForwardWritePut {
        key: &'a [u8],
        commit_ts: u64,
        value: &'a [u8],
    },
    CommitLock {
        key: &'a [u8],
        commit_ts: u64,
    },
    PutOrdinaryLock {
        key: &'a [u8],
        value: &'a [u8],
    },
    DeleteLock {
        key: &'a [u8],
    },
    Ignore,
}

fn shared_lock_modify_action(modify: rlog::SharedLockModifyRef<'_>) -> SharedLockModifyAction<'_> {
    match modify {
        rlog::SharedLockModifyRef::WritePut {
            key,
            commit_ts,
            value,
        } => {
            let write = txn_types::WriteRef::parse(value)
                .expect("shared-lock WritePut must contain a valid Write CF value");
            match write.write_type {
                // Long-value puts rely on the prewrite lock/default state. TiKV
                // apply replays them through commit_lock, so TiFlash proxy must
                // do the same instead of forwarding the bare WriteRef.
                txn_types::WriteType::Put if write.short_value.is_none() => {
                    SharedLockModifyAction::CommitLock { key, commit_ts }
                }
                txn_types::WriteType::Put | txn_types::WriteType::Delete => {
                    SharedLockModifyAction::ForwardWritePut {
                        key,
                        commit_ts,
                        value,
                    }
                }
                // Lock and rollback records are not row data for TiFlash.
                txn_types::WriteType::Lock | txn_types::WriteType::Rollback => {
                    SharedLockModifyAction::Ignore
                }
            }
        }
        rlog::SharedLockModifyRef::LockPut { key, value } => {
            if is_shared_lock_value(value) {
                SharedLockModifyAction::Ignore
            } else {
                SharedLockModifyAction::PutOrdinaryLock { key, value }
            }
        }
        rlog::SharedLockModifyRef::LockDelete { key } => SharedLockModifyAction::DeleteLock { key },
    }
}

fn apply_shared_lock_modify_action<F>(
    write_cmds: &mut Vec<WriteCmd>,
    action: SharedLockModifyAction<'_>,
    mut commit_lock: F,
) where
    F: FnMut(&mut Vec<WriteCmd>, &[u8], u64),
{
    match action {
        SharedLockModifyAction::ForwardWritePut {
            key,
            commit_ts,
            value,
        } => push_write_put(write_cmds, key, commit_ts, value),
        SharedLockModifyAction::CommitLock { key, commit_ts } => {
            commit_lock(write_cmds, key, commit_ts)
        }
        SharedLockModifyAction::PutOrdinaryLock { key, value } => {
            push_lock_put(write_cmds, key, value);
        }
        SharedLockModifyAction::DeleteLock { key } => {
            push_lock_delete(write_cmds, Key::from_raw(key));
        }
        SharedLockModifyAction::Ignore => {}
    }
}

impl<T: Transport + 'static, ER: RaftEngine> ProxyForwarder<T, ER> {
    fn handle_error_apply(
        &self,
        ob_region: &Region,
        cmd: &Cmd,
        region_state: &RegionState,
    ) -> bool {
        // We still need to pass a dummy cmd, to forward updates.
        let cmd_dummy = WriteCmds::new();
        let flash_res = self.engine_store_server_helper.handle_write_raft_cmd(
            &cmd_dummy,
            RaftCmdHeader::new(ob_region.get_id(), cmd.index, cmd.term),
        );
        match flash_res {
            EngineStoreApplyRes::None => false,
            EngineStoreApplyRes::Persist => !region_state.pending_remove,
            EngineStoreApplyRes::NotFound => false,
        }
    }

    pub fn pre_exec_admin(
        &self,
        ob_region: &Region,
        req: &AdminRequest,
        index: u64,
        term: u64,
    ) -> bool {
        match req.get_cmd_type() {
            AdminCmdType::CompactLog => {
                // There is no CompactLog in next-gen.
                warn!("AdminCmdType CompactLog is not supported in next-gen, skip");
                return true;
            }
            AdminCmdType::ComputeHash | AdminCmdType::VerifyHash => {
                // We can't support.
                return true;
            }
            AdminCmdType::TransferLeader => {
                info!("transfer leader will be ignored";
                        "region" => ?ob_region,
                        "req" => ?req,
                );
                return true;
            }
            _ => (),
        };
        false
    }

    pub fn post_exec_admin(
        &self,
        ob_region: &Region,
        cmd: &Cmd,
        apply_state: &RaftApplyState,
        region_state: &RegionState,
        _: &mut ApplyCtxInfo<'_>,
    ) -> bool {
        fail::fail_point!("on_post_exec_admin", |e| {
            e.unwrap().parse::<bool>().unwrap()
        });
        let region_id = ob_region.get_id();
        let request = cmd.request.get_admin_request();
        let response = &cmd.response;
        let admin_reponse = response.get_admin_response();
        let cmd_type = request.get_cmd_type();

        if response.get_header().has_error() {
            info!(
                "error occurs when post_exec_admin, {:?}",
                response.get_header().get_error()
            );
            return self.handle_error_apply(ob_region, cmd, region_state);
        }

        match cmd_type {
            AdminCmdType::CompactLog | AdminCmdType::ComputeHash | AdminCmdType::VerifyHash => {
                info!(
                    "observe useless admin command, skip";
                    "region_id" => region_id,
                    "peer_id" => region_state.peer_id,
                    "term" => cmd.term,
                    "index" => cmd.index,
                    "type" => ?cmd_type,
                );
                return false;
            }
            _ => {
                info!(
                    "observe admin command";
                    "region_id" => region_id,
                    "peer_id" => region_state.peer_id,
                    "term" => cmd.term,
                    "index" => cmd.index,
                    "command" => ?request
                );
            }
        }

        // We wrap `modified_region` into `mut_split()`
        let mut new_response = None;
        match cmd_type {
            AdminCmdType::CommitMerge
            | AdminCmdType::PrepareMerge
            | AdminCmdType::RollbackMerge => {
                let mut r = AdminResponse::default();
                match region_state.modified_region.as_ref() {
                    Some(region) => r.mut_split().set_left(region.clone()),
                    None => {
                        error!("empty modified region";
                            "region_id" => region_id,
                            "peer_id" => region_state.peer_id,
                            "term" => cmd.term,
                            "index" => cmd.index,
                            "command" => ?request
                        );
                        panic!("empty modified region");
                    }
                }
                new_response = Some(r);
            }
            _ => (),
        }

        let flash_res = {
            match new_response {
                Some(r) => self.engine_store_server_helper.handle_admin_raft_cmd(
                    request,
                    &r,
                    RaftCmdHeader::new(region_id, cmd.index, cmd.term),
                ),
                None => self.engine_store_server_helper.handle_admin_raft_cmd(
                    request,
                    admin_reponse,
                    RaftCmdHeader::new(region_id, cmd.index, cmd.term),
                ),
            }
        };
        let persist = match flash_res {
            EngineStoreApplyRes::None => {
                if cmd_type == AdminCmdType::CompactLog {
                    // This could only happen in mock-engine-store when we perform some related
                    // tests. Formal code should never return None for
                    // CompactLog now. If CompactLog can't be done, the
                    // engine-store should return `false` in previous `try_flush_data`.
                    error!("applying CompactLog should not return None"; "region_id" => region_id,
                            "peer_id" => region_state.peer_id, "apply_state" => ?apply_state, "cmd" => ?cmd);
                }
                false
            }
            EngineStoreApplyRes::Persist => !region_state.pending_remove,
            EngineStoreApplyRes::NotFound => {
                error!(
                    "region not found in engine-store, maybe have exec `RemoveNode` first";
                    "region_id" => region_id,
                    "peer_id" => region_state.peer_id,
                    "term" => cmd.term,
                    "index" => cmd.index,
                );
                !region_state.pending_remove
            }
        };
        if persist {
            info!("should persist admin"; "region_id" => region_id, "peer_id" => region_state.peer_id, "state" => ?apply_state);
        }
        persist
    }

    pub fn on_empty_cmd(&self, ob_region: &Region, index: u64, term: u64) {
        let region_id = ob_region.get_id();
        fail::fail_point!("on_empty_cmd_normal", |_| {});
        debug!("encounter empty cmd, maybe due to leadership change";
            "region" => ?ob_region,
            "index" => index,
            "term" => term,
        );
        // We still need to pass a dummy cmd, to forward updates.
        let cmd_dummy = WriteCmds::new();
        self.engine_store_server_helper
            .handle_write_raft_cmd(&cmd_dummy, RaftCmdHeader::new(region_id, index, term));
    }

    pub fn pre_exec_query(
        &self,
        ob_ctx: &mut ObserverContext<'_>,
        req: &RaftCmdRequest,
        apply_state: &mut RaftApplyState,
        index: u64,
        term: u64,
        applied_term: u64,
        truncated_state: &mut RaftTruncatedState,
        first_index: &mut u64,
    ) -> bool {
        let Some(cl) = rlog::get_custom_log(req) else {
            return false;
        };
        let tp = cl.get_type();
        let region_id = ob_ctx.region().get_id();

        debug!(
            "pre_exec_query";
            "region_id" => region_id,
            "index" => index,
            "term" => term,
            "applied_term" => applied_term,
            "type" => ?tp,
        );

        match tp {
            rlog::TYPE_ENGINE_META => {
                let cs = cl.get_change_set().unwrap();
                // Ingest file raft log will be handled in `post_exec_query`
                if !cs.has_ingest_files() {
                    let empty_cmds = WriteCmds::new();
                    self.engine_store_server_helper.handle_write_raft_cmd(
                        &empty_cmds,
                        RaftCmdHeader::new(region_id, index, term),
                    );
                    if apply_state.get_truncated_state().get_index() < apply_state.applied_index {
                        if !self.engine_store_server_helper.try_flush_data(
                            ob_ctx.region().get_id(),
                            false,
                            false,
                            apply_state.applied_index,
                            applied_term,
                        ) {
                            info!("can't flush data, filter CompactLog";
                                "region_id" => ?region_id,
                                "region_epoch" => ?ob_ctx.region().get_region_epoch(),
                                "index" => apply_state.applied_index,
                                "term" => applied_term,
                            );
                            return true;
                        }

                        truncated_state.set_index(apply_state.applied_index);
                        truncated_state.set_term(applied_term);

                        *first_index = entry_storage::first_index(apply_state);
                        apply_state.set_truncated_state(truncated_state.clone());
                    }
                    // Return true to skip the normal execution.
                    return true;
                }
            }
            _ => {}
        }
        false
    }

    fn commit_lock(
        &self,
        region_id: u64,
        write_cmds: &mut Vec<WriteCmd>,
        log_index: u64,
        k: &[u8],
        commit_ts: u64,
    ) {
        let encoded_lock_key = Key::from_raw(k).into_encoded();
        let lock_bin = self
            .engine_store_server_helper
            .get_lock_by_key(region_id, &encoded_lock_key);
        if lock_bin.is_empty() {
            warn!(
                "get empty lock, region id {} key {:?}, commit ts {}, log index {}",
                region_id, k, commit_ts, log_index,
            );
            return;
        }
        if is_shared_lock_value(&lock_bin) {
            warn!(
                "skip shared lock while committing, region id {} key {:?}, commit ts {}, log index {}",
                region_id, k, commit_ts, log_index,
            );
            return;
        }
        let mut lock = txn_types::Lock::parse(&lock_bin).unwrap();
        let lock_key = Key::from_raw(k);
        if lock.lock_type == LockType::Lock || lock.lock_type == LockType::Pessimistic {
            Self::del_lock(write_cmds, lock_key);
            return;
        }
        let short_value = lock.short_value.take().unwrap_or(vec![]);
        let write_type = if short_value.is_empty() {
            txn_types::WriteType::Delete
        } else {
            txn_types::WriteType::Put
        };
        let write_key = Key::from_raw(k).append_ts(commit_ts.into()).into_encoded();
        let write = txn_types::Write::new(write_type, lock.ts.into(), Some(short_value));
        let write_val = write.as_ref().to_bytes();
        write_cmds.push(WriteCmd::new(
            write_key,
            write_val,
            WriteCmdType::Put,
            ColumnFamilyType::Write,
        ));
        Self::del_lock(write_cmds, lock_key);
    }

    fn put_lock(write_cmds: &mut Vec<WriteCmd>, raw_key: &[u8], v: &[u8]) {
        push_lock_put(write_cmds, raw_key, v);
    }

    fn del_lock(write_cmds: &mut Vec<WriteCmd>, lock_key: Key) {
        push_lock_delete(write_cmds, lock_key);
    }

    pub fn post_exec_query(
        &self,
        ob_region: &Region,
        cmd: &Cmd,
        apply_state: &mut RaftApplyState,
        region_state: &RegionState,
        apply_ctx_info: &mut ApplyCtxInfo<'_>,
    ) -> bool {
        let cl = rlog::get_custom_log(&cmd.request).unwrap();
        let tp = cl.get_type();
        let index = cmd.index;
        let term = cmd.term;

        debug!(
            "post_exec_query";
            "region_id" => ob_region.get_id(),
            "index" => index,
            "term" => term,
            "type" => ?tp,
        );

        let mut write_cmds = vec![];
        let region_id = ob_region.get_id();

        match tp {
            rlog::TYPE_PREWRITE => cl.iterate_lock(|k, v| {
                Self::put_lock(&mut write_cmds, k, v);
            }),
            rlog::TYPE_PESSIMISTIC_LOCK => cl.iterate_lock(|k, v| {
                Self::put_lock(&mut write_cmds, k, v);
            }),
            rlog::TYPE_COMMIT => cl.iterate_commit(|k, commit_ts| {
                self.commit_lock(region_id, &mut write_cmds, index, k, commit_ts);
            }),
            rlog::TYPE_SHARED_LOCK_MODIFIES => {
                cl.iterate_shared_lock_modifies(|modify| {
                    let action = shared_lock_modify_action(modify);
                    apply_shared_lock_modify_action(
                        &mut write_cmds,
                        action,
                        |write_cmds, key, commit_ts| {
                            self.commit_lock(region_id, write_cmds, index, key, commit_ts)
                        },
                    );
                });
            }
            rlog::TYPE_ONE_PC => apply_one_pc_log(&cl, &mut write_cmds),
            rlog::TYPE_ROLLBACK => cl.iterate_rollback(|k, start_ts, del_lock| {
                if del_lock {
                    Self::del_lock(&mut write_cmds, Key::from_raw(k));
                }
            }),
            rlog::TYPE_PESSIMISTIC_ROLLBACK => {
                cl.iterate_del_lock(|k| {
                    Self::del_lock(&mut write_cmds, Key::from_raw(k));
                });
            }
            rlog::TYPE_ENGINE_META => {
                let cs = cl.get_change_set().unwrap();
                if cs.has_ingest_files() {
                    let cs_bin = cs.write_to_bytes().unwrap();
                    let sst_views = vec![(cs_bin.as_slice(), ColumnFamilyType::Write)];
                    let header = RaftCmdHeader::new(region_id, index, term);
                    self.engine_store_server_helper
                        .handle_ingest_sst(sst_views, header);

                    // update apply_state
                    apply_state.set_applied_index(index);
                    return true;
                }
            }
            rlog::TYPE_RESOLVE_LOCK => {
                cl.iterate_resolve_lock_entries(|entry| match entry {
                    rlog::ResolveLockLogEntry::Commit { key, commit_ts } => {
                        self.commit_lock(region_id, &mut write_cmds, index, key, commit_ts)
                    }
                    rlog::ResolveLockLogEntry::Rollback {
                        key, delete_lock, ..
                    } => {
                        if delete_lock {
                            Self::del_lock(&mut write_cmds, Key::from_raw(key));
                        }
                    }
                    rlog::ResolveLockLogEntry::SharedLockModify(modify) => {
                        let action = shared_lock_modify_action(modify);
                        apply_shared_lock_modify_action(
                            &mut write_cmds,
                            action,
                            |write_cmds, key, commit_ts| {
                                self.commit_lock(region_id, write_cmds, index, key, commit_ts)
                            },
                        );
                    }
                });
            }
            rlog::TYPE_SWITCH_MEM_TABLE => {}
            rlog::TYPE_TRIGGER_TRIM_OVER_BOUND => {}
            rlog::TYPE_TRIGGER_MAJOR_COMPACTION => {}
            rlog::TYPE_TXN_FILE_REF => {
                let txn_file_ref = cl.get_txn_file_ref().unwrap();
                self.exec_txn_file_ref(&mut write_cmds, region_id, txn_file_ref);
            }
            rlog::TYPE_SHARED_LOCK_WRITE_PUT
            | rlog::TYPE_SHARED_LOCK_LOCK_PUT
            | rlog::TYPE_SHARED_LOCK_LOCK_DELETE => {
                let action = shared_lock_modify_action(cl.get_shared_lock_modify());
                apply_shared_lock_modify_action(
                    &mut write_cmds,
                    action,
                    |write_cmds, key, commit_ts| {
                        self.commit_lock(region_id, write_cmds, index, key, commit_ts)
                    },
                );
            }

            _ => panic!("unknown custom log type"),
        }

        let mut cmds = WriteCmds::with_capacity(write_cmds.len());
        for write_cmd in &write_cmds {
            cmds.push(
                &write_cmd.key,
                &write_cmd.val,
                write_cmd.cmd_type,
                write_cmd.cf,
            );
        }
        self.engine_store_server_helper
            .handle_write_raft_cmd(&cmds, RaftCmdHeader::new(ob_region.get_id(), index, term));

        // update apply_state
        apply_state.set_applied_index(index);

        fail::fail_point!("on_post_exec_normal_end", |e| {
            e.unwrap().parse::<bool>().unwrap()
        });
        // `false` means no need to persist apply_state
        false
    }

    pub fn on_raft_message(&self, msg: &RaftMessage) -> bool {
        !self.maybe_fast_path_tick(&msg)
    }

    fn exec_txn_file_ref(
        &self,
        write_cmds: &mut Vec<WriteCmd>,
        region_id: u64,
        txn_file_ref: TxnFileRef,
    ) {
        let keyspace_id = get_keyspace_id(&self.engine, region_id);
        let encryption_key = get_region_encryption_key(&self.engine, region_id);
        let shard_ver = txn_file_ref.shard_ver;
        let start_ts = txn_file_ref.start_ts;
        info!(
            "exec_txn_file_ref, region_id: {} start_ts: {}, txn_file_ref: {:?}",
            region_id, start_ts, txn_file_ref,
        );
        let txn_file = self
            .txn_chunk_mgr
            .load_txn_file_from_ref(region_id, shard_ver, &txn_file_ref, false, encryption_key)
            .unwrap();
        if !txn_file_ref.user_meta.is_empty() {
            let um = UserMeta::from_slice(&txn_file_ref.user_meta);
            if um.is_rollback() {
                self.txn_file_rollback(write_cmds, region_id, txn_file, start_ts, keyspace_id);
            } else {
                self.txn_file_commit(write_cmds, region_id, txn_file, start_ts, &um, keyspace_id);
            }
        } else {
            self.txn_file_prewrite(write_cmds, region_id, txn_file, start_ts, keyspace_id);
        }
    }

    fn txn_file_prewrite(
        &self,
        write_cmds: &mut Vec<WriteCmd>,
        region_id: u64,
        txn_file: TxnFile,
        start_ts: u64,
        keyspace_id: u32,
    ) {
        info!(
            "txn_file_prewrite, region_id: {} start_ts: {}",
            region_id, start_ts
        );
        let lock_prefix = txn_file.get_lock_val_prefix();
        let lock = txn_types::Lock::parse(lock_prefix).unwrap();
        let primary = lock.primary.as_slice();
        let saved_lock_bin = self
            .engine_store_server_helper
            .get_lock_by_key(region_id, &primary);
        if !saved_lock_bin.is_empty() {
            let saved_lock = txn_types::Lock::parse(&saved_lock_bin).unwrap();
            if saved_lock.ts.into_inner() == start_ts {
                // Txn already prewrite, update primary lock only.
                Self::put_lock(write_cmds, primary, &lock.to_bytes());
                return;
            }
        }
        let keyspace_prefix = ApiV2::get_txn_keyspace_prefix(keyspace_id);
        let (outer_start, outer_end) = get_region_range(&self.engine, region_id);
        let (inner_start, inner_end) = (
            InnerKey::from_outer_key(&outer_start),
            InnerKey::from_outer_end_key(&outer_end),
        );
        let txn_file_iter = TxnFileIterator::new(txn_file, false);
        let mut iter = SkipOpTxnFileIterator::new(txn_file_iter, false, true);
        iter.seek(inner_start);
        while iter.valid() {
            let key = iter.key();
            if key >= inner_end {
                break;
            }
            let val = iter.value();
            if val.is_deleted() {
                iter.next();
                continue;
            }
            Self::put_lock(
                write_cmds,
                &get_outer_key(&keyspace_prefix, &key),
                &lock.to_bytes(),
            );
            iter.next();
        }
    }

    fn txn_file_rollback(
        &self,
        write_cmds: &mut Vec<WriteCmd>,
        region_id: u64,
        txn_file: TxnFile,
        start_ts: u64,
        keyspace_id: u32,
    ) {
        info!(
            "txn_file_rollback, region_id: {} start_ts: {}",
            region_id, start_ts
        );
        let keyspace_prefix = ApiV2::get_txn_keyspace_prefix(keyspace_id);
        let txn_file_iter = TxnFileIterator::new(txn_file.clone(), false);
        let mut iter = SkipOpTxnFileIterator::new(txn_file_iter, false, true);
        let (outer_start, outer_end) = get_region_range(&self.engine, region_id);
        let (inner_start, inner_end) = (
            InnerKey::from_outer_key(&outer_start),
            InnerKey::from_outer_end_key(&outer_end),
        );
        iter.seek(inner_start);
        while iter.valid() {
            let key = iter.key();
            if key >= inner_end {
                break;
            }
            let val = iter.value();
            if val.is_deleted() {
                iter.next();
                continue;
            }
            Self::del_lock(
                write_cmds,
                Key::from_raw(&get_outer_key(&keyspace_prefix, &key)),
            );
            iter.next();
        }
        let chunk_ids = txn_file.chunk_ids();
        for chunk_id in chunk_ids {
            self.txn_chunk_mgr.unsafe_remove(chunk_id);
        }
    }

    fn txn_file_commit(
        &self,
        write_cmds: &mut Vec<WriteCmd>,
        region_id: u64,
        txn_file: TxnFile,
        start_ts: u64,
        user_meta: &UserMeta,
        keyspace_id: u32,
    ) {
        info!(
            "txn_file_commit, region_id: {} start_ts: {}",
            region_id, start_ts
        );
        let keyspace_prefix = api_version::ApiV2::get_txn_keyspace_prefix(keyspace_id);
        let mut iter = TxnFileIterator::new(txn_file.clone(), false);
        let (outer_start, outer_end) = get_region_range(&self.engine, region_id);
        let (inner_start, inner_end) = (
            InnerKey::from_outer_key(&outer_start),
            InnerKey::from_outer_end_key(&outer_end),
        );
        iter.seek(inner_start);
        while iter.valid() {
            let key = iter.key();
            if key >= inner_end {
                break;
            }
            let val = iter.value();
            if val.is_deleted() {
                iter.next();
                continue;
            }
            let outer_key = get_outer_key(&keyspace_prefix, &key);
            let lock_key = Key::from_raw(&outer_key);
            if iter.get_op() == OP_LOCK {
                Self::del_lock(write_cmds, lock_key);
                iter.next();
                continue;
            }
            let value = val.get_value();
            let write_type = if value.is_empty() {
                txn_types::WriteType::Delete
            } else {
                txn_types::WriteType::Put
            };
            let write_key = Key::from_raw(&outer_key)
                .append_ts(user_meta.commit_ts.into())
                .into_encoded();
            let write =
                txn_types::Write::new(write_type, TimeStamp::new(start_ts), Some(value.to_vec()));
            let write_val = write.as_ref().to_bytes();
            write_cmds.push(WriteCmd::new(
                write_key,
                write_val,
                WriteCmdType::Put,
                ColumnFamilyType::Write,
            ));
            Self::del_lock(write_cmds, lock_key);
            iter.next();
        }
        let chunk_ids = txn_file.chunk_ids();
        for chunk_id in chunk_ids {
            self.txn_chunk_mgr.unsafe_remove(chunk_id);
        }
    }
}

fn get_outer_key(key_prefix: &[u8], key: &InnerKey<'_>) -> Vec<u8> {
    [key_prefix, &key.deref()].concat()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_one_pc_extra_record_only_forwards_lock_delete() {
        let key = b"lock_key";
        let mut builder = rlog::CustomBuilder::new();
        builder.set_type(rlog::TYPE_ONE_PC);
        builder.append_one_pc(key, b"", true, true, 7, 42);
        let request = builder.build();
        let log = rlog::CustomRaftLog::new_from_data(request.get_data());

        let mut write_cmds = vec![];
        apply_one_pc_log(&log, &mut write_cmds);

        assert_eq!(write_cmds.len(), 1);
        let cmd = &write_cmds[0];
        assert_eq!(cmd.key, Key::from_raw(key).into_encoded());
        assert!(cmd.val.is_empty());
        assert_eq!(cmd.cmd_type, WriteCmdType::Del);
        assert_eq!(cmd.cf, ColumnFamilyType::Lock);
    }

    fn write_bytes(
        write_type: txn_types::WriteType,
        start_ts: u64,
        short_value: Option<&[u8]>,
    ) -> Vec<u8> {
        txn_types::Write::new(
            write_type,
            TimeStamp::new(start_ts),
            short_value.map(|v| v.to_vec()),
        )
        .as_ref()
        .to_bytes()
    }

    #[test]
    fn test_shared_lock_modify_action_preserves_tiflash_apply_semantics() {
        let short_put = write_bytes(txn_types::WriteType::Put, 7, Some(b"short"));
        assert_eq!(
            shared_lock_modify_action(rlog::SharedLockModifyRef::WritePut {
                key: b"write_key",
                commit_ts: 42,
                value: &short_put,
            }),
            SharedLockModifyAction::ForwardWritePut {
                key: b"write_key",
                commit_ts: 42,
                value: &short_put,
            }
        );

        let long_put = write_bytes(txn_types::WriteType::Put, 7, None);
        assert_eq!(
            shared_lock_modify_action(rlog::SharedLockModifyRef::WritePut {
                key: b"write_key",
                commit_ts: 42,
                value: &long_put,
            }),
            SharedLockModifyAction::CommitLock {
                key: b"write_key",
                commit_ts: 42,
            }
        );

        let delete = write_bytes(txn_types::WriteType::Delete, 7, None);
        assert_eq!(
            shared_lock_modify_action(rlog::SharedLockModifyRef::WritePut {
                key: b"write_key",
                commit_ts: 42,
                value: &delete,
            }),
            SharedLockModifyAction::ForwardWritePut {
                key: b"write_key",
                commit_ts: 42,
                value: &delete,
            }
        );

        let lock = write_bytes(txn_types::WriteType::Lock, 7, None);
        assert_eq!(
            shared_lock_modify_action(rlog::SharedLockModifyRef::WritePut {
                key: b"write_key",
                commit_ts: 42,
                value: &lock,
            }),
            SharedLockModifyAction::Ignore
        );

        let rollback = write_bytes(txn_types::WriteType::Rollback, 7, None);
        assert_eq!(
            shared_lock_modify_action(rlog::SharedLockModifyRef::WritePut {
                key: b"write_key",
                commit_ts: 42,
                value: &rollback,
            }),
            SharedLockModifyAction::Ignore
        );

        assert_eq!(
            shared_lock_modify_action(rlog::SharedLockModifyRef::LockPut {
                key: b"shared_lock_key",
                value: b"Hshared-lock-wrapper",
            }),
            SharedLockModifyAction::Ignore
        );

        assert_eq!(
            shared_lock_modify_action(rlog::SharedLockModifyRef::LockPut {
                key: b"ordinary_lock_key",
                value: b"Pordinary-lock",
            }),
            SharedLockModifyAction::PutOrdinaryLock {
                key: b"ordinary_lock_key",
                value: b"Pordinary-lock",
            }
        );

        assert_eq!(
            shared_lock_modify_action(rlog::SharedLockModifyRef::LockDelete { key: b"lock_key" }),
            SharedLockModifyAction::DeleteLock { key: b"lock_key" }
        );
    }

    #[test]
    fn test_apply_shared_lock_modify_action_generates_proxy_write_cmds() {
        let mut write_cmds = vec![];
        let mut committed_locks = vec![];

        apply_shared_lock_modify_action(
            &mut write_cmds,
            SharedLockModifyAction::CommitLock {
                key: b"commit_key",
                commit_ts: 42,
            },
            |write_cmds, key, commit_ts| {
                committed_locks.push((key.to_vec(), commit_ts));
                push_write_put(write_cmds, key, commit_ts, b"committed_lock_value");
            },
        );
        assert_eq!(committed_locks, vec![(b"commit_key".to_vec(), 42)]);

        apply_shared_lock_modify_action(
            &mut write_cmds,
            SharedLockModifyAction::PutOrdinaryLock {
                key: b"ordinary_lock_key",
                value: b"ordinary_lock_value",
            },
            |_, _, _| unreachable!("ordinary lock put should not commit a lock"),
        );

        apply_shared_lock_modify_action(
            &mut write_cmds,
            SharedLockModifyAction::DeleteLock { key: b"lock_key" },
            |_, _, _| unreachable!("lock delete should not commit a lock"),
        );

        let write_value = write_bytes(txn_types::WriteType::Put, 7, Some(b"short"));
        apply_shared_lock_modify_action(
            &mut write_cmds,
            SharedLockModifyAction::ForwardWritePut {
                key: b"write_key",
                commit_ts: 42,
                value: &write_value,
            },
            |_, _, _| unreachable!("forwarded write put should not commit a lock"),
        );

        assert_eq!(write_cmds.len(), 4);
        let cmd = &write_cmds[0];
        assert_eq!(
            cmd.key,
            Key::from_raw(b"commit_key")
                .append_ts(42.into())
                .into_encoded()
        );
        assert_eq!(cmd.val, b"committed_lock_value");
        assert_eq!(cmd.cmd_type, WriteCmdType::Put);
        assert_eq!(cmd.cf, ColumnFamilyType::Write);

        let cmd = &write_cmds[1];
        assert_eq!(cmd.key, Key::from_raw(b"ordinary_lock_key").into_encoded());
        assert_eq!(cmd.val, b"ordinary_lock_value");
        assert_eq!(cmd.cmd_type, WriteCmdType::Put);
        assert_eq!(cmd.cf, ColumnFamilyType::Lock);

        let cmd = &write_cmds[2];
        assert_eq!(cmd.key, Key::from_raw(b"lock_key").into_encoded());
        assert!(cmd.val.is_empty());
        assert_eq!(cmd.cmd_type, WriteCmdType::Del);
        assert_eq!(cmd.cf, ColumnFamilyType::Lock);

        let cmd = &write_cmds[3];
        assert_eq!(
            cmd.key,
            Key::from_raw(b"write_key")
                .append_ts(42.into())
                .into_encoded()
        );
        assert_eq!(cmd.val, write_value);
        assert_eq!(cmd.cmd_type, WriteCmdType::Put);
        assert_eq!(cmd.cf, ColumnFamilyType::Write);
    }

    #[test]
    fn test_shared_lock_value_detection() {
        assert!(is_shared_lock_value(b"Hshared-lock-wrapper"));
        assert!(!is_shared_lock_value(b"Pordinary-lock"));
        assert!(!is_shared_lock_value(b""));
    }
}
