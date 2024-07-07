// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.
use std::{convert::TryInto, ops::Deref};

use api_version::{ApiV2, KeyMode, KvFormat};
use cloud_encryption::EncryptionKey;
use engine_traits::Peekable;
use kvengine::{
    table::{InnerKey, SkipOpTxnFileIterator, TxnFile, TxnFileIterator, OP_LOCK},
    Iterator, UserMeta,
};
use kvenginepb::TxnFileRef;
use kvproto::raft_serverpb::RaftTruncatedState;
use raftstore::coprocessor::ObserverContext;
use txn_types::TimeStamp;

use crate::core::{common::*, ProxyForwarder};

impl<T: Transport + 'static, ER: RaftEngine> ProxyForwarder<T, ER> {
    fn handle_ingest_sst_for_engine_store(
        &self,
        ob_region: &Region,
        ssts: &Vec<engine_traits::SstMetaInfo>,
        index: u64,
        term: u64,
    ) -> EngineStoreApplyRes {
        let mut ssts_wrap = vec![];
        let mut sst_views = vec![];

        info!("begin handle ingest sst";
            "region" => ?ob_region,
            "index" => index,
            "term" => term,
        );

        for sst in ssts {
            let sst = &sst.meta;
            if sst.get_cf_name() == engine_traits::CF_LOCK {
                panic!("should not ingest sst of lock cf");
            }

            // We still need this to filter error ssts.
            if let Err(e) = check_sst_for_ingestion(sst, ob_region) {
                error!(?e;
                 "proxy ingest fail";
                 "sst" => ?sst,
                 "region" => ?ob_region,
                );
                break;
            }

            ssts_wrap.push((
                self.sst_importer.get_path(sst),
                name_to_cf(sst.get_cf_name()),
            ));
        }

        for (path, cf) in &ssts_wrap {
            sst_views.push((path.to_str().unwrap().as_bytes(), *cf));
        }

        self.engine_store_server_helper.handle_ingest_sst(
            sst_views,
            RaftCmdHeader::new(ob_region.get_id(), index, term),
        )
    }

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
                if !self.engine_store_server_helper.try_flush_data(
                    ob_region.get_id(),
                    false,
                    false,
                    index,
                    term,
                ) {
                    info!("can't flush data, filter CompactLog";
                        "region_id" => ?ob_region.get_id(),
                        "region_epoch" => ?ob_region.get_region_epoch(),
                        "index" => index,
                        "term" => term,
                        "compact_index" => req.get_compact_log().get_compact_index(),
                        "compact_term" => req.get_compact_log().get_compact_term(),
                    );
                    return true;
                }
                // Otherwise, we can exec CompactLog, without later rolling
                // back.
            }
            AdminCmdType::ComputeHash | AdminCmdType::VerifyHash => {
                // We can't support.
                return true;
            }
            AdminCmdType::TransferLeader => {
                error!("transfer leader won't exec";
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
                    "observe useless admin command";
                    "region_id" => region_id,
                    "peer_id" => region_state.peer_id,
                    "term" => cmd.term,
                    "index" => cmd.index,
                    "type" => ?cmd_type,
                );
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
        let cl = rlog::get_custom_log(req).unwrap();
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
        let lock_key = Key::from_raw(k).into_encoded();
        let lock_bin = self
            .engine_store_server_helper
            .get_lock_by_key(region_id, &lock_key);
        if lock_bin.is_empty() {
            warn!(
                "get empty lock, region id {} key {:?}, commit ts {}, log index {}",
                region_id, k, commit_ts, log_index,
            );
            return;
        }
        let mut lock = txn_types::Lock::parse(&lock_bin).unwrap();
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
        write_cmds.push(WriteCmd::new(
            Key::from_raw(raw_key).into_encoded(),
            v.to_vec(),
            WriteCmdType::Put,
            ColumnFamilyType::Lock,
        ));
    }

    fn del_lock(write_cmds: &mut Vec<WriteCmd>, encoded_lock_key: Vec<u8>) {
        write_cmds.push(WriteCmd::new(
            encoded_lock_key,
            vec![],
            WriteCmdType::Del,
            ColumnFamilyType::Lock,
        ));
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
            rlog::TYPE_ONE_PC => {
                cl.iterate_one_pc(|k, v, is_extra, del_lock, start_ts, commit_ts| {
                    if is_extra {
                        return;
                    }
                    let write_key = Key::from_raw(k).append_ts(commit_ts.into()).into_encoded();
                    let write_type = if v.len() == 0 {
                        txn_types::WriteType::Delete
                    } else {
                        txn_types::WriteType::Put
                    };
                    let write =
                        txn_types::Write::new(write_type, start_ts.into(), Some(v.to_vec()));
                    let write_val = write.as_ref().to_bytes();
                    write_cmds.push(WriteCmd::new(
                        write_key,
                        write_val,
                        WriteCmdType::Put,
                        ColumnFamilyType::Write,
                    ));
                    if del_lock {
                        Self::del_lock(&mut write_cmds, Key::from_raw(k).into_encoded());
                    }
                })
            }
            rlog::TYPE_ROLLBACK => cl.iterate_rollback(|k, start_ts, del_lock| {
                if del_lock {
                    Self::del_lock(&mut write_cmds, Key::from_raw(k).into_encoded());
                }
            }),
            rlog::TYPE_PESSIMISTIC_ROLLBACK => {
                cl.iterate_del_lock(|k| {
                    Self::del_lock(&mut write_cmds, Key::from_raw(k).into_encoded());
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
            rlog::TYPE_RESOLVE_LOCK => cl.iterate_resolve_lock(|tp, k, ts, del_lock| match tp {
                rlog::TYPE_COMMIT => self.commit_lock(region_id, &mut write_cmds, index, k, ts),
                rlog::TYPE_ROLLBACK => {
                    if del_lock {
                        Self::del_lock(&mut write_cmds, Key::from_raw(k).into_encoded());
                    }
                }
                _ => unreachable!("unexpected custom log type: {:?}", tp),
            }),
            rlog::TYPE_SWITCH_MEM_TABLE => {}
            rlog::TYPE_TRIGGER_TRIM_OVER_BOUND => {}
            rlog::TYPE_TRIGGER_MAJOR_COMPACTION => {}
            rlog::TYPE_TXN_FILE_REF => {
                let txn_file_ref = cl.get_txn_file_ref().unwrap();
                self.exec_txn_file_ref(&mut write_cmds, region_id, txn_file_ref);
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

        // `false` means no need to persist apply_state
        false
    }

    pub fn on_raft_message(&self, msg: &RaftMessage) -> bool {
        !self.maybe_fast_path_tick(&msg)
    }

    fn get_region_encryption_key(&self, keyspace_id: u32) -> Option<EncryptionKey> {
        let master_key = self.engine.get_master_key().unwrap();
        let encryption_key = keys::keyspace_encryption_key_key(keyspace_id);
        self.engine
            .get_value_cf(CF_RAFT, &encryption_key)
            .map(|k| k.map(|data| master_key.decrypt_encryption_key(&data).unwrap()))
            .unwrap_or_default()
    }

    fn get_keyspace_id(&self, region_id: u64) -> u32 {
        let region_state_key = keys::region_state_key(region_id);
        let mut state = RegionLocalState::default();
        self.engine
            .get_value_cf(CF_RAFT, &region_state_key)
            .map(|k| k.map(|s| state.merge_from_bytes(&s).unwrap()))
            .unwrap_or_default();

        let enc_outer_start = state.get_region().get_start_key().to_vec();
        let outer_start = Key::from_encoded_slice(&enc_outer_start).to_raw().unwrap();
        let keyspace_id = if ApiV2::parse_key_mode(&outer_start) == KeyMode::Txn {
            ApiV2::get_u32_keyspace_id(ApiV2::get_keyspace_id(&outer_start))
        } else {
            0
        };
        keyspace_id
    }

    fn get_region_range(&self, region_id: u64) -> (Vec<u8>, Vec<u8>) {
        let region_state_key = keys::region_state_key(region_id);
        let mut state = RegionLocalState::default();
        self.engine
            .get_value_cf(CF_RAFT, &region_state_key)
            .map(|k| k.map(|s| state.merge_from_bytes(&s).unwrap()))
            .unwrap_or_default();

        let enc_outer_start = state.get_region().get_start_key().to_vec();
        let enc_outer_end = state.get_region().get_end_key().to_vec();
        let outer_start = Key::from_encoded_slice(&enc_outer_start).to_raw().unwrap();
        let outer_end = Key::from_encoded_slice(&enc_outer_end).to_raw().unwrap();
        (outer_start, outer_end)
    }

    fn get_region_inner_key_off(&self, region_id: u64) -> usize {
        let keyspace_id = self.get_keyspace_id(region_id);
        let keyspace_inner_key = keys::keyspace_inner_key_off_key(keyspace_id);
        let inner_key_off = self
            .engine
            .get_value_cf(CF_RAFT, &keyspace_inner_key)
            .map(|k| {
                k.map(|s| u32::from_be_bytes(s[0..4].try_into().unwrap()) as usize)
                    .unwrap()
            })
            .unwrap_or_default();
        inner_key_off
    }

    fn exec_txn_file_ref(
        &self,
        write_cmds: &mut Vec<WriteCmd>,
        region_id: u64,
        txn_file_ref: TxnFileRef,
    ) {
        let keyspace_id = self.get_keyspace_id(region_id);
        let encryption_key = self.get_region_encryption_key(keyspace_id);
        let shard_ver = txn_file_ref.shard_ver;
        let start_ts = txn_file_ref.start_ts;
        info!(
            "exec_txn_file_ref, region_id: {} start_ts: {}, txn_file_ref: {:?}",
            region_id, start_ts, txn_file_ref,
        );
        let txn_file = self
            .txn_chunk_mgr
            .load_txn_file_from_ref(region_id, shard_ver, &txn_file_ref, encryption_key)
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
        let inner_key_off = self.get_region_inner_key_off(region_id);
        let key_prefix = &keyspace_prefix[..inner_key_off];
        let (outer_start, outer_end) = self.get_region_range(region_id);
        let (inner_start, inner_end) = (
            InnerKey::from_outer_key(&outer_start, inner_key_off),
            InnerKey::from_outer_end_key(&outer_end, inner_key_off),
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
                &get_outer_key(key_prefix, &key),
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
        let inner_key_off = self.get_region_inner_key_off(region_id);
        let key_prefix = &keyspace_prefix[..inner_key_off];
        let (outer_start, outer_end) = self.get_region_range(region_id);
        let (inner_start, inner_end) = (
            InnerKey::from_outer_key(&outer_start, inner_key_off),
            InnerKey::from_outer_end_key(&outer_end, inner_key_off),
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
            let encoded_lock_key = Key::from_raw(&get_outer_key(key_prefix, &key)).into_encoded();
            Self::del_lock(write_cmds, encoded_lock_key);
            iter.next();
        }
        let chunk_ids = txn_file.chunk_ids();
        for chunk_id in chunk_ids {
            self.txn_chunk_mgr.remove(chunk_id);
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
        let inner_key_off = self.get_region_inner_key_off(region_id);
        let key_prefix = &keyspace_prefix[..inner_key_off];
        let (outer_start, outer_end) = self.get_region_range(region_id);
        let (inner_start, inner_end) = (
            InnerKey::from_outer_key(&outer_start, inner_key_off),
            InnerKey::from_outer_end_key(&outer_end, inner_key_off),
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
            let outer_key = get_outer_key(key_prefix, &key);
            let encoded_lock_key = Key::from_raw(&outer_key).into_encoded();
            if iter.get_op() == OP_LOCK {
                Self::del_lock(write_cmds, encoded_lock_key);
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
            Self::del_lock(write_cmds, encoded_lock_key);
            iter.next();
        }
        let chunk_ids = txn_file.chunk_ids();
        for chunk_id in chunk_ids {
            self.txn_chunk_mgr.remove(chunk_id);
        }
    }
}

fn get_outer_key(key_prefix: &[u8], key: &InnerKey<'_>) -> Vec<u8> {
    [key_prefix, &key.deref()].concat()
}
