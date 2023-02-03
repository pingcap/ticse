// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    ops::{DerefMut, Sub},
    path::PathBuf,
    str::FromStr,
    sync::{atomic::Ordering, mpsc, Arc, Mutex, RwLock},
};

use crate::time::{Instant, Duration};

use collections::HashMap;
use engine_tiflash::FsStatsExt;
use engine_traits::SstMetaInfo;
use kvproto::{
    metapb::Region,
    raft_cmdpb::{AdminCmdType, AdminRequest, AdminResponse, CmdType, RaftCmdRequest},
    raft_serverpb::{RaftApplyState, RaftTruncatedState},
};
use protobuf::Message;
use raft::StateRole;
use raftstore::{
    coprocessor::{
        AdminObserver, ApplyCtxInfo, ApplySnapshotObserver, BoxAdminObserver,
        BoxApplySnapshotObserver, BoxPdTaskObserver, BoxQueryObserver, BoxRegionChangeObserver,
        BoxUpdateSafeTsObserver, Cmd, Coprocessor, CoprocessorHost, ObserverContext,
        PdTaskObserver, QueryObserver, RegionChangeEvent, RegionChangeObserver, RegionState,
        StoreSizeInfo, UpdateSafeTsObserver,
    },
    store,
    store::{check_sst_for_ingestion, fsm::{apply::ApplyResult, ExecResult}, rlog, snap::plain_file_used, SnapKey},
};
use sst_importer::SstImporter;
use tikv_util::{debug, error, info, warn};
use txn_types::{Key, LockType};
use yatp::{
    pool::{Builder, ThreadPool},
    task::future::TaskCell,
};



use crate::{
    gen_engine_store_server_helper,
    interfaces::root::{DB as ffi_interfaces, DB::EngineStoreApplyRes},
    name_to_cf, ColumnFamilyType, EngineStoreServerHelper, RaftCmdHeader, RawCppPtr, TiFlashEngine,
    WriteCmdType, WriteCmd, WriteCmds, CF_LOCK,
};

#[allow(clippy::from_over_into)]
impl Into<engine_tiflash::FsStatsExt> for ffi_interfaces::StoreStats {
    fn into(self) -> FsStatsExt {
        FsStatsExt {
            available: self.fs_stats.avail_size,
            capacity: self.fs_stats.capacity_size,
            used: self.fs_stats.used_size,
        }
    }
}

pub struct TiFlashFFIHub {
    pub engine_store_server_helper: &'static EngineStoreServerHelper,
}
unsafe impl Send for TiFlashFFIHub {}
unsafe impl Sync for TiFlashFFIHub {}
impl engine_tiflash::FFIHubInner for TiFlashFFIHub {
    fn get_store_stats(&self) -> engine_tiflash::FsStatsExt {
        self.engine_store_server_helper
            .handle_compute_store_stats()
            .into()
    }
}

pub struct PtrWrapper(RawCppPtr);

unsafe impl Send for PtrWrapper {}
unsafe impl Sync for PtrWrapper {}

#[derive(Default, Debug)]
pub struct PrehandleContext {
    // tracer holds ptr of snapshot prehandled by TiFlash side.
    pub tracer: HashMap<SnapKey, Arc<PrehandleTask>>,
}

#[derive(Debug)]
pub struct PrehandleTask {
    pub recv: mpsc::Receiver<PtrWrapper>,
    pub peer_id: u64,
}

impl PrehandleTask {
    fn new(recv: mpsc::Receiver<PtrWrapper>, peer_id: u64) -> Self {
        PrehandleTask { recv, peer_id }
    }
}
unsafe impl Send for PrehandleTask {}
unsafe impl Sync for PrehandleTask {}

pub struct TiFlashObserver {
    pub store_id: u64,
    pub engine_store_server_helper: &'static EngineStoreServerHelper,
    pub engine: TiFlashEngine,
    pub sst_importer: Arc<SstImporter>,
    pub pre_handle_snapshot_ctx: Arc<Mutex<PrehandleContext>>,
    pub snap_handle_pool_size: usize,
    pub apply_snap_pool: Option<Arc<ThreadPool<TaskCell>>>,
    pub pending_delete_ssts: Arc<RwLock<Vec<SstMetaInfo>>>,

    commited_locks: Arc<Mutex<HashMap<(Vec<u8>, u64), Vec<u8>>>>,
    last_commited_locks: Arc<Mutex<HashMap<(Vec<u8>, u64), Vec<u8>>>>,
    last_switch_time: Arc<Mutex<Instant>>,

}

impl Clone for TiFlashObserver {
    fn clone(&self) -> Self {
        TiFlashObserver {
            store_id: self.store_id,
            engine_store_server_helper: self.engine_store_server_helper,
            engine: self.engine.clone(),
            sst_importer: self.sst_importer.clone(),
            pre_handle_snapshot_ctx: self.pre_handle_snapshot_ctx.clone(),
            snap_handle_pool_size: self.snap_handle_pool_size,
            apply_snap_pool: self.apply_snap_pool.clone(),
            pending_delete_ssts: self.pending_delete_ssts.clone(),
            commited_locks: self.commited_locks.clone(),
            last_commited_locks: self.last_commited_locks.clone(),
            last_switch_time: self.last_switch_time.clone(),
        }
    }
}

// TiFlash observer's priority should be higher than all other observers, to
// avoid being bypassed.
const TIFLASH_OBSERVER_PRIORITY: u32 = 0;

impl TiFlashObserver {
    pub fn new(
        store_id: u64,
        engine: engine_tiflash::RocksEngine,
        sst_importer: Arc<SstImporter>,
        snap_handle_pool_size: usize,
    ) -> Self {
        let engine_store_server_helper =
            gen_engine_store_server_helper(engine.engine_store_server_helper);
        // start thread pool for pre handle snapshot
        let snap_pool = Builder::new(tikv_util::thd_name!("region-task"))
            .max_thread_count(snap_handle_pool_size)
            .build_future_pool();
        TiFlashObserver {
            store_id,
            engine_store_server_helper,
            engine,
            sst_importer,
            pre_handle_snapshot_ctx: Arc::new(Mutex::new(PrehandleContext::default())),
            snap_handle_pool_size,
            apply_snap_pool: Some(Arc::new(snap_pool)),
            pending_delete_ssts: Arc::new(RwLock::new(vec![])),
            commited_locks: Arc::new(Mutex::new(Default::default())),
            last_commited_locks: Arc::new(Mutex::new(Default::default())),
            last_switch_time: Arc::new(Mutex::new(Instant::now())),
        }
    }

    pub fn register_to<E: engine_traits::KvEngine>(
        &self,
        coprocessor_host: &mut CoprocessorHost<E>,
    ) {
        // If a observer is repeatedly registered, it can run repeated logic.
        coprocessor_host.registry.register_admin_observer(
            TIFLASH_OBSERVER_PRIORITY,
            BoxAdminObserver::new(self.clone()),
        );
        coprocessor_host.registry.register_query_observer(
            TIFLASH_OBSERVER_PRIORITY,
            BoxQueryObserver::new(self.clone()),
        );
        coprocessor_host.registry.register_apply_snapshot_observer(
            TIFLASH_OBSERVER_PRIORITY,
            BoxApplySnapshotObserver::new(self.clone()),
        );
        coprocessor_host.registry.register_region_change_observer(
            TIFLASH_OBSERVER_PRIORITY,
            BoxRegionChangeObserver::new(self.clone()),
        );
        coprocessor_host.registry.register_pd_task_observer(
            TIFLASH_OBSERVER_PRIORITY,
            BoxPdTaskObserver::new(self.clone()),
        );
        coprocessor_host.registry.register_update_safe_ts_observer(
            TIFLASH_OBSERVER_PRIORITY,
            BoxUpdateSafeTsObserver::new(self.clone()),
        );
    }

    fn handle_ingest_sst_for_engine_store(
        &self,
        ob_ctx: &mut ObserverContext<'_>,
        ssts: &Vec<engine_traits::SstMetaInfo>,
        index: u64,
        term: u64,
    ) -> EngineStoreApplyRes {
        let mut ssts_wrap = vec![];
        let mut sst_views = vec![];

        info!("begin handle ingest sst";
            "region" => ?ob_ctx.region(),
            "index" => index,
            "term" => term,
        );

        for sst in ssts {
            let sst = &sst.meta;
            if sst.get_cf_name() == engine_traits::CF_LOCK {
                panic!("should not ingest sst of lock cf");
            }

            // We still need this to filter error ssts.
            if let Err(e) = check_sst_for_ingestion(sst, ob_ctx.region()) {
                error!(?e;
                 "proxy ingest fail";
                 "sst" => ?sst,
                 "region" => ?&ob_ctx.region(),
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

        let res = self.engine_store_server_helper.handle_ingest_sst(
            sst_views,
            RaftCmdHeader::new(ob_ctx.region().get_id(), index, term),
        );
        res
    }

    fn handle_error_apply(
        &self,
        ob_ctx: &mut ObserverContext<'_>,
        cmd: &Cmd,
        region_state: &RegionState,
    ) -> bool {
        // We still need to pass a dummy cmd, to forward updates.
        let cmd_dummy = WriteCmds::new();
        let flash_res = self.engine_store_server_helper.handle_write_raft_cmd(
            &cmd_dummy,
            RaftCmdHeader::new(ob_ctx.region().get_id(), cmd.index, cmd.term),
        );
        match flash_res {
            EngineStoreApplyRes::None => false,
            EngineStoreApplyRes::Persist => !region_state.pending_remove,
            EngineStoreApplyRes::NotFound => false,
        }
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
        let commit_key = (lock_key.clone(), commit_ts.into());

        let mut commited_locks = self.commited_locks.lock().unwrap();
        let mut last_commited_locks = self.last_commited_locks.lock().unwrap();
        let mut last_switch_time = self.last_switch_time.lock().unwrap();

        if commited_locks.contains_key(&commit_key)
            || last_commited_locks.contains_key(&commit_key) {
            warn!(
                "duplicated commit for key {:?}, region id {}, commit ts {}, log index {}",
                k, region_id, commit_ts, log_index,
            );
        } else {
            commited_locks.insert(commit_key, lock_bin.to_vec());
        }
        let now = Instant::now();
        if now.sub(*last_switch_time) > Duration::from_secs(60) {
            *last_switch_time = now;
            *last_commited_locks = commited_locks.clone();
            commited_locks.clear();
        }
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
}

impl Coprocessor for TiFlashObserver {
    fn stop(&self) {
        info!("shutdown tiflash observer"; "store_id" => self.store_id);
        self.apply_snap_pool.as_ref().unwrap().shutdown();
    }
}

impl AdminObserver for TiFlashObserver {
    fn pre_exec_admin(
        &self,
        ob_ctx: &mut ObserverContext<'_>,
        req: &AdminRequest,
        index: u64,
        term: u64,
    ) -> bool {
        match req.get_cmd_type() {
            AdminCmdType::CompactLog => {
                if !self.engine_store_server_helper.try_flush_data(
                    ob_ctx.region().get_id(),
                    false,
                    false,
                    index,
                    term,
                ) {
                    info!("can't flush data, filter CompactLog";
                        "region_id" => ?ob_ctx.region().get_id(),
                        "region_epoch" => ?ob_ctx.region().get_region_epoch(),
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
                        "region" => ?ob_ctx.region(),
                        "req" => ?req,
                );
                return true;
            }
            _ => (),
        };
        false
    }

    fn post_exec_admin(
        &self,
        ob_ctx: &mut ObserverContext<'_>,
        cmd: &Cmd,
        apply_state: &RaftApplyState,
        region_state: &RegionState,
        _: &mut ApplyCtxInfo<'_>,
    ) -> bool {
        fail::fail_point!("on_post_exec_admin", |e| {
            e.unwrap().parse::<bool>().unwrap()
        });
        let request = cmd.request.get_admin_request();
        let response = &cmd.response;
        let admin_reponse = response.get_admin_response();
        let cmd_type = request.get_cmd_type();

        if response.get_header().has_error() {
            info!(
                "error occurs when apply_admin_cmd, {:?}",
                response.get_header().get_error()
            );
            return self.handle_error_apply(ob_ctx, cmd, region_state);
        }

        match cmd_type {
            AdminCmdType::CompactLog | AdminCmdType::ComputeHash | AdminCmdType::VerifyHash => {
                info!(
                    "observe useless admin command";
                    "region_id" => ob_ctx.region().get_id(),
                    "peer_id" => region_state.peer_id,
                    "term" => cmd.term,
                    "index" => cmd.index,
                    "type" => ?cmd_type,
                );
            }
            _ => {
                info!(
                    "observe admin command";
                    "region_id" => ob_ctx.region().get_id(),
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
                            "region_id" => ob_ctx.region().get_id(),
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
                    RaftCmdHeader::new(ob_ctx.region().get_id(), cmd.index, cmd.term),
                ),
                None => self.engine_store_server_helper.handle_admin_raft_cmd(
                    request,
                    admin_reponse,
                    RaftCmdHeader::new(ob_ctx.region().get_id(), cmd.index, cmd.term),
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
                    error!("applying CompactLog should not return None"; "region_id" => ob_ctx.region().get_id(),
                            "peer_id" => region_state.peer_id, "apply_state" => ?apply_state, "cmd" => ?cmd);
                }
                false
            }
            EngineStoreApplyRes::Persist => !region_state.pending_remove,
            EngineStoreApplyRes::NotFound => {
                error!(
                    "region not found in engine-store, maybe have exec `RemoveNode` first";
                    "region_id" => ob_ctx.region().get_id(),
                    "peer_id" => region_state.peer_id,
                    "term" => cmd.term,
                    "index" => cmd.index,
                );
                !region_state.pending_remove
            }
        };
        if persist {
            info!("should persist admin"; "region_id" => ob_ctx.region().get_id(), "peer_id" => region_state.peer_id, "state" => ?apply_state);
        }
        persist
    }
}

impl QueryObserver for TiFlashObserver {
    fn on_empty_cmd(&self, ob_ctx: &mut ObserverContext<'_>, index: u64, term: u64) {
        fail::fail_point!("on_empty_cmd_normal", |_| {});
        debug!("encounter empty cmd, maybe due to leadership change";
            "region" => ?ob_ctx.region(),
            "index" => index,
            "term" => term,
        );
        // We still need to pass a dummy cmd, to forward updates.
        let cmd_dummy = WriteCmds::new();
        self.engine_store_server_helper.handle_write_raft_cmd(
            &cmd_dummy,
            RaftCmdHeader::new(ob_ctx.region().get_id(), index, term),
        );
    }

    fn post_exec_query(
        &self,
        ob_ctx: &mut ObserverContext<'_>,
        cmd: &Cmd,
        apply_state: &mut RaftApplyState,
        region_state: &RegionState,
        apply_ctx_info: &mut ApplyCtxInfo<'_>,
    ) -> bool {
        fail::fail_point!("on_post_exec_normal", |e| {
            e.unwrap().parse::<bool>().unwrap()
        });
        let mut write_cmds = vec![];
        let cl = rlog::get_custom_log(&cmd.request).unwrap();
        let region_id = ob_ctx.region().get_id();
        let tp = cl.get_type();
        match tp {
            rlog::TYPE_PREWRITE => cl.iterate_lock(|k, v| {
                Self::put_lock(&mut write_cmds, k, v);
            }),
            rlog::TYPE_PESSIMISTIC_LOCK => cl.iterate_lock(|k, v| {
                Self::put_lock(&mut write_cmds, k, v);
            }),
            rlog::TYPE_COMMIT => cl.iterate_commit(|k, commit_ts| {
                self.commit_lock(region_id, &mut write_cmds, cmd.index, k, commit_ts);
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
                    let header =
                        RaftCmdHeader::new(region_id, cmd.index, cmd.term);
                    let _ = self
                        .engine_store_server_helper
                        .handle_ingest_sst(sst_views, header);
                    return true;
                }
            }
            rlog::TYPE_RESOLVE_LOCK => cl.iterate_resolve_lock(|tp, k, ts, del_lock| match tp {
                rlog::TYPE_COMMIT => {
                    self.commit_lock(region_id, &mut write_cmds, cmd.index, k, ts)
                }
                rlog::TYPE_ROLLBACK => {
                    if del_lock {
                        Self::del_lock(&mut write_cmds, Key::from_raw(k).into_encoded());
                    }
                }
                _ => unreachable!("unexpected custom log type: {:?}", tp),
            }),
            rlog::TYPE_SWITCH_MEM_TABLE => {}
            rlog::TYPE_TRIGGER_TRIM_OVER_BOUND => {}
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
        let _ = {
            self.engine_store_server_helper.handle_write_raft_cmd(
                &cmds,
                RaftCmdHeader::new(ob_ctx.region().get_id(), cmd.index, cmd.term),
            )
        };
        if tp == rlog::TYPE_ENGINE_META
            && apply_state.get_truncated_state().get_index() < apply_state.applied_index
        {
            let mut truncated_state = RaftTruncatedState::new();
            truncated_state.set_index(apply_state.applied_index);
            truncated_state.set_term(cmd.term);
            let mut request = AdminRequest::new();
            request.set_cmd_type(AdminCmdType::CompactLog);
            let compact_log = request.mut_compact_log();
            compact_log.set_compact_index(truncated_state.get_index());
            compact_log.set_compact_term(truncated_state.get_term());
            let response = AdminResponse::new();
            let compact_log_res = self.engine_store_server_helper.handle_admin_raft_cmd(
                &request,
                &response,
                RaftCmdHeader::new(ob_ctx.region().get_id(), cmd.index, cmd.term),
            );
            if let EngineStoreApplyRes::Persist = compact_log_res {
                apply_state
                    .set_truncated_state(truncated_state.clone());
                // let first_index = apply_state.get_truncated_state().get_index() + 1;
                // let apply_res = ApplyResult::Res(ExecResult::CompactLog {
                //     state: truncated_state,
                //     first_index,
                // });
                return true;
            }
        }
        true
    }
}

impl UpdateSafeTsObserver for TiFlashObserver {
    fn on_update_safe_ts(&self, region_id: u64, self_safe_ts: u64, leader_safe_ts: u64) {
        self.engine_store_server_helper.handle_safe_ts_update(
            region_id,
            self_safe_ts,
            leader_safe_ts,
        )
    }
}

impl RegionChangeObserver for TiFlashObserver {
    fn on_region_changed(
        &self,
        ob_ctx: &mut ObserverContext<'_>,
        e: RegionChangeEvent,
        _: StateRole,
    ) {
        if e == RegionChangeEvent::Destroy {
            info!(
                "observe destroy";
                "region_id" => ob_ctx.region().get_id(),
                "store_id" => self.store_id,
            );
            self.engine_store_server_helper
                .handle_destroy(ob_ctx.region().get_id());
        }
    }

    #[allow(clippy::match_like_matches_macro)]
    fn pre_persist(
        &self,
        ob_ctx: &mut ObserverContext<'_>,
        is_finished: bool,
        cmd: Option<&RaftCmdRequest>,
    ) -> bool {
        let should_persist = if is_finished {
            true
        } else {
            let cmd = cmd.unwrap();
            if cmd.has_admin_request() {
                match cmd.get_admin_request().get_cmd_type() {
                    // Merge needs to get the latest apply index.
                    AdminCmdType::CommitMerge | AdminCmdType::RollbackMerge => true,
                    _ => false,
                }
            } else {
                false
            }
        };
        if should_persist {
            debug!(
            "observe pre_persist, persist";
            "region_id" => ob_ctx.region().get_id(),
            "store_id" => self.store_id,
            );
        } else {
            debug!(
            "observe pre_persist";
            "region_id" => ob_ctx.region().get_id(),
            "store_id" => self.store_id,
            "is_finished" => is_finished,
            );
        };
        should_persist
    }

    fn pre_write_apply_state(&self, _ob_ctx: &mut ObserverContext<'_>) -> bool {
        fail::fail_point!("on_pre_persist_with_finish", |_| { true });
        false
    }
}

impl PdTaskObserver for TiFlashObserver {
    fn on_compute_engine_size(&self, store_size: &mut Option<StoreSizeInfo>) {
        let stats = self.engine_store_server_helper.handle_compute_store_stats();
        let _ = store_size.insert(StoreSizeInfo {
            capacity: stats.fs_stats.capacity_size,
            used: stats.fs_stats.used_size,
            avail: stats.fs_stats.avail_size,
        });
    }
}

fn retrieve_sst_files(snap: &store::Snapshot) -> Vec<(PathBuf, ColumnFamilyType)> {
    let mut sst_views: Vec<(PathBuf, ColumnFamilyType)> = vec![];
    let mut ssts = vec![];
    for cf_file in snap.cf_files() {
        // Skip empty cf file.
        // CfFile is changed by dynamic region.
        if cf_file.size.is_empty() {
            continue;
        }

        if cf_file.size[0] == 0 {
            continue;
        }

        if plain_file_used(cf_file.cf) {
            assert!(cf_file.cf == CF_LOCK);
        }
        // We have only one file for each cf for now.
        let mut full_paths = cf_file.file_paths();
        assert!(!full_paths.is_empty());
        if full_paths.len() != 1 {
            // Multi sst files for one cf.
            tikv_util::info!("observe multi-file snapshot";
                "snap" => ?snap,
                "cf" => ?cf_file.cf,
                "total" => full_paths.len(),
            );
            for f in full_paths.into_iter() {
                ssts.push((f, name_to_cf(cf_file.cf)));
            }
        } else {
            // Old case, one file for one cf.
            ssts.push((full_paths.remove(0), name_to_cf(cf_file.cf)));
        }
    }
    for (s, cf) in ssts.iter() {
        sst_views.push((PathBuf::from_str(s).unwrap(), *cf));
    }
    sst_views
}

fn pre_handle_snapshot_impl(
    engine_store_server_helper: &'static EngineStoreServerHelper,
    peer_id: u64,
    ssts: Vec<(PathBuf, ColumnFamilyType)>,
    region: &Region,
    snap_key: &SnapKey,
) -> PtrWrapper {
    let idx = snap_key.idx;
    let term = snap_key.term;
    let ptr = {
        let sst_views = ssts
            .iter()
            .map(|(b, c)| (b.to_str().unwrap().as_bytes(), c.clone()))
            .collect();
        engine_store_server_helper.pre_handle_snapshot(region, peer_id, sst_views, idx, term)
    };
    PtrWrapper(ptr)
}

impl ApplySnapshotObserver for TiFlashObserver {
    #[allow(clippy::single_match)]
    fn pre_apply_snapshot(
        &self,
        ob_ctx: &mut ObserverContext<'_>,
        peer_id: u64,
        snap_key: &store::SnapKey,
        snap: Option<&store::Snapshot>,
    ) {
        info!("pre apply snapshot";
            "peer_id" => peer_id,
            "region_id" => ob_ctx.region().get_id(),
            "snap_key" => ?snap_key,
            "pending" => self.engine.pending_applies_count.load(Ordering::SeqCst),
        );
        fail::fail_point!("on_ob_pre_handle_snapshot", |_| {});

        let snap = match snap {
            None => return,
            Some(s) => s,
        };

        fail::fail_point!("on_ob_pre_handle_snapshot_delete", |_| {
            let ssts = retrieve_sst_files(snap);
            for (pathbuf, _) in ssts.iter() {
                debug!("delete snapshot file"; "path" => ?pathbuf);
                std::fs::remove_file(pathbuf.as_path()).unwrap();
            }
            return;
        });

        let (sender, receiver) = mpsc::channel();
        let task = Arc::new(PrehandleTask::new(receiver, peer_id));
        {
            let mut lock = self.pre_handle_snapshot_ctx.lock().unwrap();
            let ctx = lock.deref_mut();
            ctx.tracer.insert(snap_key.clone(), task.clone());
        }

        let engine_store_server_helper = self.engine_store_server_helper;
        let region = ob_ctx.region().clone();
        let snap_key = snap_key.clone();
        let ssts = retrieve_sst_files(snap);
        match self.apply_snap_pool.as_ref() {
            Some(p) => {
                self.engine
                    .pending_applies_count
                    .fetch_add(1, Ordering::SeqCst);
                p.spawn(async move {
                    // The original implementation is in `Snapshot`, so we don't need to care abort
                    // lifetime.
                    fail::fail_point!("before_actually_pre_handle", |_| {});
                    let res = pre_handle_snapshot_impl(
                        engine_store_server_helper,
                        task.peer_id,
                        ssts,
                        &region,
                        &snap_key,
                    );
                    match sender.send(res) {
                        Err(_e) => error!("pre apply snapshot err when send to receiver"),
                        Ok(_) => (),
                    }
                });
            }
            None => {
                // quit background pre handling
                warn!("apply_snap_pool is not initialized";
                    "peer_id" => peer_id,
                    "region_id" => ob_ctx.region().get_id()
                );
            }
        }
    }

    fn post_apply_snapshot(
        &self,
        ob_ctx: &mut ObserverContext<'_>,
        peer_id: u64,
        snap_key: &store::SnapKey,
        snap: Option<&store::Snapshot>,
    ) {
        fail::fail_point!("on_ob_post_apply_snapshot", |_| {
            return;
        });
        info!("post apply snapshot";
            "peer_id" => ?peer_id,
            "snap_key" => ?snap_key,
            "region" => ?ob_ctx.region(),
        );
        let snap = match snap {
            None => return,
            Some(s) => s,
        };
        let maybe_snapshot = {
            let mut lock = self.pre_handle_snapshot_ctx.lock().unwrap();
            let ctx = lock.deref_mut();
            ctx.tracer.remove(snap_key)
        };
        let need_retry = match maybe_snapshot {
            Some(t) => {
                let neer_retry = match t.recv.recv() {
                    Ok(snap_ptr) => {
                        info!("get prehandled snapshot success";
                            "peer_id" => peer_id,
                            "snap_key" => ?snap_key,
                            "region_id" => ob_ctx.region().get_id(),
                            "pending" => self.engine.pending_applies_count.load(Ordering::SeqCst),
                        );
                        self.engine_store_server_helper
                            .apply_pre_handled_snapshot(snap_ptr.0);
                        false
                    }
                    Err(_) => {
                        info!("background pre-handle snapshot get error";
                            "peer_id" => peer_id,
                            "snap_key" => ?snap_key,
                            "region_id" => ob_ctx.region().get_id(),
                            "pending" => self.engine.pending_applies_count.load(Ordering::SeqCst),
                        );
                        true
                    }
                };
                self.engine
                    .pending_applies_count
                    .fetch_sub(1, Ordering::SeqCst);
                info!("apply snapshot finished";
                    "peer_id" => peer_id,
                    "snap_key" => ?snap_key,
                    "region" => ?ob_ctx.region(),
                    "pending" => self.engine.pending_applies_count.load(Ordering::SeqCst),
                );
                neer_retry
            }
            None => {
                // We can't find background pre-handle task, maybe:
                // 1. we can't get snapshot from snap manager at that time.
                // 2. we disabled background pre handling.
                info!("pre-handled snapshot not found";
                    "peer_id" => peer_id,
                    "snap_key" => ?snap_key,
                    "region_id" => ob_ctx.region().get_id(),
                    "pending" => self.engine.pending_applies_count.load(Ordering::SeqCst),
                );
                true
            }
        };
        if need_retry {
            let ssts = retrieve_sst_files(snap);
            let ptr = pre_handle_snapshot_impl(
                self.engine_store_server_helper,
                peer_id,
                ssts,
                ob_ctx.region(),
                snap_key,
            );
            info!("re-gen pre-handled snapshot success";
                "peer_id" => peer_id,
                "snap_key" => ?snap_key,
                "region_id" => ob_ctx.region().get_id(),
            );
            self.engine_store_server_helper
                .apply_pre_handled_snapshot(ptr.0);
            info!("apply snapshot finished";
                "peer_id" => peer_id,
                "snap_key" => ?snap_key,
                "region" => ?ob_ctx.region(),
                "pending" => self.engine.pending_applies_count.load(Ordering::SeqCst),
            );
        }
    }

    fn should_pre_apply_snapshot(&self) -> bool {
        true
    }
}
