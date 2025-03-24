// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::{HashMap, HashSet},
    fs, mem,
    net::SocketAddr,
    ops::Deref,
    path::PathBuf,
    process::{Child, Command},
    str::FromStr,
    sync::Arc,
    thread::sleep,
    time::Duration,
};

use api_version::{api_v2::KEYSPACE_PREFIX_LEN, ApiV2};
use cdc::{CdcEvent, Conn, ConnId};
use futures::executor::block_on;
use grpcio::{ChannelBuilder, EnvBuilder, ServerBuilder};
use grpcio_health::{create_health, HealthService, ServingStatus};
use hyper::http;
use kvengine::{
    dfs::{Dfs, S3Fs},
    table::InnerKey,
    UserMeta, GLOBAL_SHARD_END_KEY, LOCK_CF, WRITE_CF,
};
use kvproto::{
    cdcpb,
    cdcpb::{
        create_change_data, ChangeDataRequest, Event, EventLogType, EventRow, EventRowOpType,
        ResolvedTs,
    },
    errorpb::EpochNotMatch,
    metapb,
    metapb::{NodeState, RegionEpoch},
    pdpb::StoreStats,
    raft_cmdpb::AdminRequest,
    tikvpb::create_tikv,
};
use merged_engine::{MergedEngine, MergedEngineContext};
use native_br::common::{get_latest_backup_meta, send_request_to_store};
use nix::{
    sys::signal::{kill, Signal},
    unistd::Pid,
};
use pd_client::{PdClient, RegionStat, RpcClient};
use resolved_ts::Resolver;
use rfengine::{RfEngine, TRUNCATE_ALL_INDEX};
use rfstore::store::ApplyContext;
use security::{SecurityConfig, SecurityManager};
use serde_derive::{Deserialize, Serialize};
use tikv_util::{codec, codec::bytes::decode_bytes, info, init_task_local_sync, thd_name, warn};
use txn_types::{LockType, TimeStamp};

use crate::{
    apply_observer::{CdcApplyObserver, RegionEvents},
    scheduler::ChangefeedRequest,
    CdcMsg, ReplicationScheduler, ReplicationService, ReplicationWorkerConfig,
};

const MAX_INITIALIZE_SCAN_BATCH_BYTES: usize = 1024 * 1024;

struct TaskContext {
    states: TaskStates,
    pd_client: Arc<dyn PdClient>,
    resolver: Resolver,
}

impl TaskContext {
    fn new(states: TaskStates, pd_client: Arc<dyn PdClient>) -> Self {
        Self {
            states,
            pd_client,
            resolver: Resolver::new(0),
        }
    }

    fn kill_pd_process(&self) -> cdc::Result<()> {
        self.kill_process(self.states.pd_pid)
    }

    fn kill_cdc_process(&self) -> cdc::Result<()> {
        self.kill_process(self.states.cdc_pid)
    }

    fn kill_tidb_process(&self) -> cdc::Result<()> {
        self.kill_process(self.states.tidb_pid)
    }

    fn kill_process(&self, pid: i32) -> cdc::Result<()> {
        if pid > 0 {
            let pid = Pid::from_raw(pid);
            kill(pid, Signal::SIGTERM).map_err(|e| cdc::Error::Io(e.into()))?;
        }
        Ok(())
    }
}

#[derive(Serialize, Deserialize, Clone, Debug, Default)]
struct TaskStates {
    feeds: HashMap<String, ChangefeedRequest>,
    pd_url: String,
    cdc_addr: String,

    // used in local mode.
    pd_pid: i32,
    cdc_pid: i32,

    // used in k8s.
    pd_sts_name: String,
    cdc_sts_name: String,

    // used for test
    tidb_port: Option<u16>,
    tidb_pid: i32,
}

impl TaskStates {
    fn marshal(&self) -> bytes::Bytes {
        serde_json::to_vec(self).unwrap().into()
    }
}

/// information about a ChangeDataRequest.
struct RequestInfo {
    conn_id: ConnId,
    region_version: u64,
    start_key: Vec<u8>,
    end_key: Vec<u8>,
    resolved_ts: TimeStamp,
}

impl RequestInfo {
    fn in_range(&self, key: &[u8]) -> bool {
        key >= self.start_key.as_slice() && key < self.end_key.as_slice()
    }
}

#[derive(Default)]
struct RegionRequests {
    keyspace_id: u32,
    requests: HashMap<u64, RequestInfo>,
}

impl RegionRequests {
    fn add(&mut self, request: &ChangeDataRequest, conn_id: ConnId) {
        let request_id = request.get_request_id();
        let region_version = request.get_region_epoch().get_version();
        let (start_key, end_key) = build_request_range(request);
        let request_info = RequestInfo {
            conn_id,
            region_version,
            start_key,
            end_key,
            resolved_ts: TimeStamp::zero(),
        };
        self.requests.insert(request_id, request_info);
    }
}

pub struct ReplicationWorker {
    data_dir: PathBuf,
    ctx: MergedEngineContext,
    config: ReplicationWorkerConfig,
    merged_engine: MergedEngine,
    grpc_server: Option<grpcio::Server>,

    tasks: HashMap<u32, TaskContext>,
    cdc_addrs: Arc<dashmap::DashMap<u32, String>>,

    conns: HashMap<ConnId, Conn>,

    tx: tikv_util::mpsc::Sender<CdcMsg>,
    rx: tikv_util::mpsc::Receiver<CdcMsg>,

    apply_ctx: ApplyContext,

    region_requests: HashMap<u64, RegionRequests>,
    conn_regions: HashMap<ConnId, HashSet<u64>>,
    region_to_keyspace: HashMap<u64, u32>,

    last_update_time: TimeStamp,
    stop: bool,
}

impl ReplicationWorker {
    pub fn new(
        pd: Arc<dyn PdClient>,
        fs: Arc<S3Fs>,
        data_dir: String,
        security: SecurityConfig,
        config: ReplicationWorkerConfig,
    ) -> Option<Self> {
        let data_dir = PathBuf::from(data_dir);
        let merged_engine_dir = data_dir.join("merged_engine");
        fs::create_dir_all(merged_engine_dir.as_path()).unwrap();
        let master_key = fs.get_runtime().block_on(security.new_master_key());
        let ctx = MergedEngineContext {
            pd,
            fs,
            local_dir: merged_engine_dir,
            security_config: Arc::new(security),
            config: config.merged_engine.clone(),
            master_key,
        };

        let cluster_id = ctx.pd.get_cluster_id().unwrap();
        let runtime = ctx.fs.get_runtime();
        let cluster_backup = runtime
            .block_on(get_latest_backup_meta(&ctx.fs, cluster_id))
            .unwrap();
        let backup_ts = TimeStamp::new(cluster_backup.backup_ts);
        let merged_engine = MergedEngine::new(ctx.clone(), cluster_backup).ok()?;
        let keyspace_ids = merged_engine.get_keyspaces();
        let mut tasks = HashMap::new();
        let cdc_addrs = Arc::new(dashmap::DashMap::new());
        for keyspace_id in keyspace_ids {
            let states_bin = merged_engine.get_keyspace_states(keyspace_id).unwrap();
            let states: TaskStates = serde_json::from_slice(&states_bin).unwrap();
            cdc_addrs.insert(keyspace_id, states.cdc_addr.clone());
            let pd_client = new_task_pd_client(states.pd_url.clone());
            let task_ctx = TaskContext::new(states, pd_client);
            tasks.insert(keyspace_id, task_ctx);
        }

        let mut apply_ctx =
            ApplyContext::new(merged_engine.get_kv(), Some(merged_engine.get_router()));
        let (tx, rx) = tikv_util::mpsc::unbounded();
        let apply_observer = CdcApplyObserver::new(merged_engine.get_kv(), tx.clone());
        apply_ctx.set_apply_observer(Box::new(apply_observer));
        let mut worker = Self {
            data_dir,
            config,
            ctx,
            merged_engine,
            grpc_server: None,
            tasks,
            cdc_addrs,
            conns: Default::default(),
            tx: tx.clone(),
            rx,
            apply_ctx,
            region_requests: Default::default(),
            conn_regions: Default::default(),
            region_to_keyspace: Default::default(),
            last_update_time: backup_ts,
            stop: false,
        };
        let env = Arc::new(
            EnvBuilder::new()
                .cq_count(2)
                .name_prefix(thd_name!("grpc-server"))
                .build(),
        );
        let channel_args = ChannelBuilder::new(env.clone())
            .stream_initial_window_size(2 * 1024 * 1024)
            .max_concurrent_stream(1024)
            .max_receive_message_len(-1)
            .max_send_message_len(-1)
            .http2_max_ping_strikes(i32::MAX) // For pings without data from clients.
            .keepalive_time(Duration::from_secs(10))
            .keepalive_timeout(Duration::from_secs(3))
            .build_args();
        let addr = SocketAddr::from_str(&worker.config.grpc_addr).unwrap();
        let security_mgr = worker.ctx.pd.get_security_mgr();
        let service = ReplicationService::new(worker.merged_engine.get_kv(), tx.clone());
        let health_service = HealthService::default();
        health_service.set_serving_status("", ServingStatus::Serving);
        let sb = ServerBuilder::new(env)
            .channel_args(channel_args)
            .register_service(create_change_data(service.clone()))
            .register_service(create_tikv(service))
            .register_service(create_health(health_service));
        let sb = security_mgr.bind(sb, &addr.ip().to_string(), addr.port());
        let mut grpc_server = sb.build().unwrap();
        grpc_server.start();
        worker.grpc_server = Some(grpc_server);
        Some(worker)
    }

    pub fn scheduler(&self) -> ReplicationScheduler {
        ReplicationScheduler::new(self.tx.clone(), self.cdc_addrs.clone())
    }

    pub fn run(&mut self) {
        let _enter = self.ctx.fs.get_runtime().enter();
        loop {
            let res = self.rx.recv_timeout(Duration::from_millis(100));
            match res {
                Ok(msg) => {
                    self.handle_msg(msg).unwrap();
                    while let Ok(msg) = self.rx.try_recv() {
                        self.handle_msg(msg).unwrap();
                    }
                }
                Err(err) => {
                    if err.is_disconnected() {
                        return;
                    }
                }
            }
            if self.stop {
                return;
            }
            self.send_resolved_ts();
            self.maybe_update_merged_engine();
        }
    }

    fn handle_msg(&mut self, msg: CdcMsg) -> cdc::Result<()> {
        match msg {
            CdcMsg::NewTask {
                keyspace_id,
                request,
            } => self.handle_new_task(keyspace_id, request),
            CdcMsg::OpenConn(conn) => self.handle_open_conn(conn),
            CdcMsg::Register { request, conn_id } => {
                self.handle_register(request, conn_id)?;
            }
            CdcMsg::Deregister(conn_id) => {
                self.handle_deregister(conn_id);
            }
            CdcMsg::Applied {
                region_id,
                region_events,
            } => {
                self.handle_applied(region_id, region_events)?;
            }
            CdcMsg::AppliedAdmin {
                region_id,
                region_version,
                admin,
            } => {
                self.handle_applied_admin(region_id, region_version, admin);
            }
            CdcMsg::RemoveTask {
                keyspace_id,
                change_feed_id,
            } => {
                let task_ctx = self.tasks.get_mut(&keyspace_id).unwrap();
                task_ctx.states.feeds.remove(&change_feed_id);
                if task_ctx.states.feeds.is_empty() {
                    self.cdc_addrs.remove(&keyspace_id);
                    task_ctx.kill_cdc_process()?;
                    task_ctx.kill_tidb_process()?;
                    task_ctx.kill_pd_process()?;
                    self.tasks.remove(&keyspace_id);
                    let keyspace_regions = self.merged_engine.get_keyspace_regions(keyspace_id);
                    let kv = self.merged_engine.get_kv();
                    keyspace_regions.iter().for_each(|region_id| {
                        self.region_to_keyspace.remove(region_id);
                        self.region_requests.remove(region_id);
                        kv.remove_shard(*region_id);
                    });
                    self.merged_engine.remove_keyspace(keyspace_id);
                }
            }
            CdcMsg::Stop => {
                self.stop = true;
            }
        }
        Ok(())
    }

    fn handle_new_task(&mut self, keyspace_id: u32, request: ChangefeedRequest) {
        #[allow(clippy::map_entry)]
        if !self.tasks.contains_key(&keyspace_id) {
            let task_ctx = self.new_task_context(keyspace_id, &request);
            let states = task_ctx.states.marshal();
            self.tasks.insert(keyspace_id, task_ctx);
            init_task_local_sync(|| {
                self.merged_engine
                    .set_keyspace_states(keyspace_id, states)
                    .unwrap();
            })
        }
        let task_ctx = self.tasks.get_mut(&keyspace_id).unwrap();
        Self::report_store_to_pd(&task_ctx.pd_client, self.ctx.config.merged_store_id);
        let keyspace_region_ids = self.merged_engine.get_keyspace_regions(keyspace_id);
        let raft = self.merged_engine.get_raft();
        for region_id in keyspace_region_ids {
            Self::report_region_to_pd(&raft, &task_ctx.pd_client, region_id);
        }
        let client = self
            .ctx
            .pd
            .get_security_mgr()
            .http_client(hyper::Client::builder())
            .unwrap();
        let cdc_addr = task_ctx.states.cdc_addr.clone();
        let new_cdc_task_uri = format!("http://{}/api/v2/changefeeds", &cdc_addr);
        let new_cdc_task_body = serde_json::to_string(&request).unwrap();
        info!(
            "create new cdc task {} {}",
            new_cdc_task_uri, new_cdc_task_body
        );
        let req = http::Request::builder()
            .uri(new_cdc_task_uri)
            .method("POST")
            .body(new_cdc_task_body.into())
            .unwrap();
        sleep(Duration::from_secs(5));
        let resp = block_on(client.request(req)).unwrap();
        if resp.status() != 200 {
            let body = block_on(hyper::body::to_bytes(resp.into_body())).unwrap();
            warn!(
                "create new cdc task failed {}",
                String::from_utf8_lossy(&body)
            );
        }
        self.cdc_addrs.insert(keyspace_id, cdc_addr);
    }

    fn handle_open_conn(&mut self, conn: Conn) {
        let conn_id = conn.get_id();
        self.conns.insert(conn_id, conn);
    }

    fn handle_register(&mut self, request: ChangeDataRequest, conn_id: ConnId) -> cdc::Result<()> {
        let region_id = request.region_id;
        let request_id = request.get_request_id();
        let keyspace_id = self.get_keyspace_id(region_id);
        let conn = self.conns.get(&conn_id).unwrap();
        let shard_opt = self.merged_engine.get_kv().get_shard(request.region_id);
        if shard_opt.is_none() {
            let mut error = cdcpb::Error::new();
            let not_found = error.mut_region_not_found();
            not_found.set_region_id(request.region_id);
            Self::send_error_event(conn, &request, error);
            return Ok(());
        }
        let shard = shard_opt.unwrap();
        if shard.ver != request.get_region_epoch().get_version() {
            let mut error = cdcpb::Error::new();
            error.set_epoch_not_match(EpochNotMatch::new());
            Self::send_error_event(conn, &request, error);
            return Ok(());
        }
        info!("cdc register {:?}, conn_id {:?}", request, conn_id);
        let region_changes = self.region_requests.entry(region_id).or_default();
        region_changes.keyspace_id = keyspace_id;
        region_changes.add(&request, conn_id);
        self.conn_regions
            .entry(conn_id)
            .or_default()
            .insert(region_id);
        let mut event_rows = vec![];
        let snap_access = shard.new_snap_access();
        let keyspace_prefix_len = keyspace_prefix_len(keyspace_id);
        let task_ctx = self.tasks.get_mut(&keyspace_id).unwrap();
        let resolver = &mut task_ctx.resolver;
        let mut entries_bytes = 0;
        let do_send_rows = |event_rows: &mut Vec<EventRow>| -> cdc::Result<()> {
            let mut new_event = Event::new();
            new_event.set_region_id(region_id);
            new_event.set_request_id(request_id);
            new_event
                .mut_entries()
                .set_entries(mem::take(event_rows).into());
            info!("send event {:?}", new_event);
            conn.get_sink()
                .unbounded_send(CdcEvent::Event(new_event), false)?;
            Ok(())
        };
        let (start_key, end_key) = build_request_range_for_keyspace(keyspace_id, &request);
        // scan locks for resolver to track.
        let mut lock_iter = snap_access.new_iterator(LOCK_CF, false, false, None, false);
        lock_iter.set_range(start_key.clone().into(), end_key.clone().into());
        while lock_iter.valid() {
            let mut event_row = EventRow::new();
            let lock_key = lock_iter.key();
            event_row.set_key(lock_key[keyspace_prefix_len..].to_vec());
            let lock_val = lock_iter.val();
            let mut lock = txn_types::Lock::parse(lock_val).unwrap();
            match lock.lock_type {
                LockType::Put => {
                    event_row.set_op_type(EventRowOpType::Put);
                }
                LockType::Delete => event_row.set_op_type(EventRowOpType::Delete),
                _ => {
                    lock_iter.next();
                    continue;
                }
            }
            event_row.set_start_ts(lock.ts.into_inner());
            resolver.track_lock(lock.ts, event_row.get_key().to_vec(), None);
            let val = lock.short_value.take().unwrap_or_default();
            event_row.set_value(val);
            event_row.set_type(EventLogType::Prewrite);
            entries_bytes += event_row.get_key().len() + event_row.get_value().len();
            event_rows.push(event_row);
            if entries_bytes > MAX_INITIALIZE_SCAN_BATCH_BYTES {
                do_send_rows(&mut event_rows)?;
                entries_bytes = 0;
            }
            lock_iter.next();
        }
        let checkpoint_ts = request.get_checkpoint_ts();
        info!(
            "{}:{} incremental scan checkpoint ts {} max_ts {}",
            region_id,
            request_id,
            checkpoint_ts,
            shard.get_max_ts()
        );
        // scan incremental write after checkpoint ts;
        let mut write_iter = snap_access.new_delta_write_iterator(checkpoint_ts);
        write_iter.seek(InnerKey::from_outer_key(&start_key));
        let inner_end_key = InnerKey::from_outer_end_key(&end_key);
        while write_iter.valid() {
            let key = write_iter.key();
            if key >= inner_end_key {
                info!("delta break on {:?}", inner_end_key);
                break;
            }
            let val = write_iter.value();
            if val.is_deleted() || val.version < request.get_checkpoint_ts() {
                write_iter.next();
                continue;
            }
            let um = UserMeta::from_slice(val.user_meta());
            let mut event_row = EventRow::new();
            event_row.set_start_ts(um.start_ts);
            event_row.set_commit_ts(um.commit_ts);
            event_row.set_key(key.deref().to_vec());
            if val.get_value().is_empty() {
                event_row.set_op_type(EventRowOpType::Delete);
            } else {
                event_row.set_op_type(EventRowOpType::Put);
            }
            event_row.set_value(val.get_value().to_vec());
            let mut outer_key = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
            outer_key.extend_from_slice(key.deref());
            let old_value = snap_access.get(WRITE_CF, &outer_key, um.commit_ts - 1);
            if !old_value.get_value().is_empty() {
                event_row.set_old_value(old_value.get_value().to_vec());
            }
            event_row.set_type(EventLogType::Committed);
            entries_bytes += event_row.get_key().len() + event_row.get_value().len();
            info!("delta add event row {:?}", event_row);
            event_rows.push(event_row);
            if entries_bytes > MAX_INITIALIZE_SCAN_BATCH_BYTES {
                do_send_rows(&mut event_rows)?;
                entries_bytes = 0;
            }
            write_iter.next_all_version();
        }
        let mut init_row = EventRow::new();
        init_row.set_type(EventLogType::Initialized);
        event_rows.push(init_row);
        do_send_rows(&mut event_rows)?;
        Ok(())
    }

    fn send_error_event(conn: &Conn, request: &ChangeDataRequest, error: cdcpb::Error) {
        let mut event = Event::new();
        event.set_region_id(request.region_id);
        event.set_request_id(request.request_id);
        event.set_error(error);
        conn.get_sink()
            .unbounded_send(CdcEvent::Event(event), false)
            .unwrap();
    }

    fn handle_deregister(&mut self, conn_id: ConnId) {
        self.conns.remove(&conn_id);
        if let Some(conn_regions) = self.conn_regions.remove(&conn_id) {
            for region_id in conn_regions {
                if let Some(region_change) = self.region_requests.get_mut(&region_id) {
                    region_change.requests.retain(|_, v| v.conn_id != conn_id);
                    if region_change.requests.is_empty() {
                        self.region_requests.remove(&region_id);
                    }
                }
            }
        }
    }

    fn handle_applied(&mut self, region_id: u64, region_events: RegionEvents) -> cdc::Result<()> {
        if let Some(region_requests) = self.region_requests.get_mut(&region_id) {
            for (&request_id, req_info) in &mut region_requests.requests {
                let conn = self.conns.get(&req_info.conn_id).unwrap();
                for event in &region_events.events {
                    let mut event_to_send = Event::new();
                    event_to_send.set_request_id(request_id);
                    event_to_send.set_region_id(region_id);
                    event_to_send.set_index(event.get_index());
                    if event.has_entries() {
                        let entries_to_send = event_to_send.mut_entries().mut_entries();
                        for entry in event.get_entries().get_entries() {
                            if req_info.in_range(entry.get_key()) {
                                entries_to_send.push(entry.clone());
                            }
                        }
                    }
                    conn.get_sink()
                        .unbounded_send(CdcEvent::Event(event_to_send), false)?;
                }
            }
            let task_ctx = self.tasks.get_mut(&region_requests.keyspace_id).unwrap();
            for (track_key, start_ts) in region_events.tracked_locks {
                if start_ts == 0 {
                    task_ctx.resolver.untrack_lock(&track_key, None);
                } else {
                    task_ctx
                        .resolver
                        .track_lock(start_ts.into(), track_key, None);
                }
            }
        }
        Ok(())
    }

    fn handle_applied_admin(&mut self, region_id: u64, region_version: u64, admin: AdminRequest) {
        let raft = self.merged_engine.get_raft();
        let keyspace_id = self.get_keyspace_id(region_id);
        let task_ctx = self.tasks.get(&keyspace_id).unwrap();
        Self::report_region_to_pd(&raft, &task_ctx.pd_client, region_id);
        if admin.has_splits() {
            let split = admin.get_splits();
            for req in split.get_requests() {
                Self::report_region_to_pd(&raft, &task_ctx.pd_client, req.get_new_region_id());
            }
        }
        if let Some(region_requests) = self.region_requests.get_mut(&region_id) {
            let mut requests_to_remove = vec![];
            for (&request_id, request) in &region_requests.requests {
                if request.region_version <= region_version {
                    requests_to_remove.push(request_id);
                }
            }
            for request_id in requests_to_remove {
                let request = region_requests.requests.remove(&request_id).unwrap();
                let conn = self.conns.get(&request.conn_id).unwrap();
                let mut event = Event::new();
                event.set_region_id(region_id);
                event.set_request_id(request_id);
                let mut error = cdcpb::Error::new();
                error.set_epoch_not_match(EpochNotMatch::new());
                event.set_error(error);
                info!("{} send error event {:?}", region_id, event);
                conn.get_sink()
                    .unbounded_send(CdcEvent::Event(event), false)
                    .unwrap();
            }
            if region_requests.requests.is_empty() {
                self.region_requests.remove(&region_id);
            }
        }
    }

    fn get_keyspace_id(&mut self, region_id: u64) -> u32 {
        *self.region_to_keyspace.entry(region_id).or_insert_with(|| {
            self.merged_engine
                .get_region_progress(region_id)
                .unwrap()
                .keyspace_id
        })
    }

    fn send_resolved_ts(&mut self) {
        for task in self.tasks.values_mut() {
            task.resolver.resolve(self.last_update_time);
        }
        for (&region_id, region_request) in &mut self.region_requests {
            if let Some(task_ctx) = self.tasks.get_mut(&region_request.keyspace_id) {
                let ts = task_ctx.resolver.resolved_ts();
                for (&request_id, req_info) in &mut region_request.requests {
                    if req_info.resolved_ts != ts {
                        let mut resolved_ts = ResolvedTs::default();
                        resolved_ts.set_regions(vec![region_id]);
                        resolved_ts.set_request_id(request_id);
                        resolved_ts.set_ts(ts.into_inner());
                        info!(
                            "send resolved_ts {:?} to request {}",
                            resolved_ts, request_id
                        );
                        let conn = self.conns.get(&req_info.conn_id).unwrap();
                        conn.get_sink()
                            .unbounded_send(CdcEvent::ResolvedTs(resolved_ts), false)
                            .unwrap();
                        req_info.resolved_ts = ts;
                    }
                }
            };
        }
    }

    fn maybe_update_merged_engine(&mut self) {
        if TimeStamp::physical_now() - self.last_update_time.physical() < 3000 {
            return;
        }
        let _enter = self.ctx.fs.get_runtime().enter();
        let new_timestamp = block_on(self.ctx.pd.get_tso()).unwrap();

        let security_mgr = self.ctx.pd.get_security_mgr();
        let stores =
            native_br::common::get_all_stores_except_tiflash(self.ctx.pd.as_ref()).unwrap();
        for store in stores {
            let store_id = store.get_id();
            let store_progress = self.merged_engine.get_store_progress(store_id).unwrap();
            let epoch = store_progress.epoch;
            let start_off = store_progress.offset;
            let uri = security_mgr
                .build_uri(format!(
                    "{}/rfengine/wal_chunk?epoch_id={}&start_off={}&end_off=0",
                    &store.status_address, epoch, start_off
                ))
                .unwrap();
            let req = http::Request::get(uri.clone())
                .body(hyper::Body::empty())
                .unwrap();
            let data = block_on(send_request_to_store(req, &store, &security_mgr)).unwrap();
            self.merged_engine
                .update_wal(store_id, epoch, start_off, data)
                .unwrap();
        }
        self.merged_engine.sync_merged(&mut self.apply_ctx).unwrap();
        self.apply_ctx.flush_observer();
        self.last_update_time = new_timestamp;
    }

    fn report_store_to_pd(pd_client: &Arc<dyn PdClient>, store_id: u64) {
        let mut store_stat = StoreStats::new();
        store_stat.set_store_id(store_id);
        store_stat.set_region_count(0);
        store_stat.set_capacity(100 * 1024 * 1024 * 1024);
        store_stat.set_used_size(50 * 1024 * 1024 * 1024);
        let resp = pd_client.store_heartbeat(store_stat, None, None);
        tokio::spawn(async move {
            if let Err(err) = resp.await {
                warn!("store heartbeat failed"; "err" => ?err);
            }
        });
    }

    fn report_region_to_pd(raft: &RfEngine, pd_client: &Arc<dyn PdClient>, region_id: u64) {
        if raft.get_truncated_index(region_id) == Some(TRUNCATE_ALL_INDEX) {
            // region has been merged.
            return;
        }
        let mut region_local_state = rfstore::store::load_last_peer_state(raft, region_id).unwrap();
        let mut region = region_local_state.take_region();
        region.set_start_key(Self::trim_keyspace_prefix(region.get_start_key()));
        region.set_end_key(Self::trim_keyspace_prefix(region.get_end_key()));
        info!("report region to pd event {:?}", region);
        let leader = region.get_peers()[0].clone();
        let mut stats = RegionStat::default();
        stats.approximate_kv_size = 100 * 1024 * 1024;
        stats.approximate_keys = 1000000;
        stats.approximate_size = 100 * 1024 * 1024;
        // TODO: retry on heartbeat failed.
        let resp = pd_client.region_heartbeat(1, region, leader, stats, None);
        tokio::spawn(async move {
            if let Err(err) = resp.await {
                warn!("region heartbeat failed"; "err" => ?err);
            }
        });
    }

    fn trim_keyspace_prefix(mut region_key: &[u8]) -> Vec<u8> {
        let raw_key = codec::bytes::decode_bytes(&mut region_key, false).unwrap();
        if raw_key.len() == 4 {
            vec![]
        } else {
            codec::bytes::encode_bytes(&raw_key[4..])
        }
    }

    fn new_task_context(&self, keyspace_id: u32, feed: &ChangefeedRequest) -> TaskContext {
        let pd_process = self.start_local_pd(keyspace_id);
        let pd_url = local_proc_url(self.local_pd_client_port(keyspace_id));
        let pd_client = new_task_pd_client(pd_url.clone());
        let mut store = metapb::Store::new();
        store.set_id(self.ctx.config.merged_store_id);
        store.set_node_state(NodeState::Serving);
        store.set_address(self.config.grpc_addr.clone());
        store.set_version("7.5.0".to_string());
        let mut initial_region = metapb::Region::new();
        initial_region.set_id(1);
        let mut initial_peer = metapb::Peer::new();
        initial_peer.set_id(1);
        initial_peer.set_store_id(self.ctx.config.merged_store_id);
        initial_region.set_peers(vec![initial_peer].into());
        let mut initial_epoch = RegionEpoch::new();
        initial_epoch.set_version(1);
        initial_epoch.set_conf_ver(1);
        initial_region.set_region_epoch(initial_epoch);
        pd_client.bootstrap_cluster(store, initial_region).unwrap();
        let cdc_addr = self.local_cdc_server_addr(keyspace_id);
        let cdc_process = self.start_local_cdc(keyspace_id, &cdc_addr, &pd_url);
        let tidb_process = self.start_local_tidb(keyspace_id);
        let mut states = TaskStates::default();
        let feed_id = feed
            .changefeed_id
            .clone()
            .unwrap_or(keyspace_id.to_string());
        states.feeds.insert(feed_id, feed.clone());
        states.pd_url = pd_url;
        states.cdc_addr = cdc_addr;
        states.tidb_port = Some(self.local_tidb_port(keyspace_id));
        states.pd_pid = pd_process.id() as i32;
        states.cdc_pid = cdc_process.id() as i32;
        states.tidb_pid = tidb_process.id() as i32;
        TaskContext::new(states, pd_client)
    }

    fn start_local_pd(&self, keyspace_id: u32) -> Child {
        let name = format!("pd-{}", keyspace_id);
        let data_dir = self.data_dir.join(&name);
        fs::create_dir_all(&data_dir).unwrap();
        let log_file = self.data_dir.join(format!("{}.log", name));
        let initial_cluster = format!("pd={}", self.local_pd_peer_url(keyspace_id));
        let config_file = self.data_dir.join(format!("{}.toml", name));
        fs::write(&config_file, PD_CONFIG).unwrap();
        let mut cmd = Command::new(&self.config.pd_bin_path);
        cmd.arg("--name=pd")
            .arg(format!("--data-dir={}", data_dir.display()))
            .arg(format!("--log-file={}", log_file.display()))
            .arg(format!(
                "--client-urls={}",
                local_proc_url(self.local_pd_client_port(keyspace_id)),
            ))
            .arg(format!(
                "--peer-urls={}",
                self.local_pd_peer_url(keyspace_id)
            ))
            .arg(format!("--initial-cluster={}", initial_cluster))
            .arg(format!("--config={}", config_file.display()));
        info!("start pd-server"; "cmd" => ?cmd);
        cmd.spawn().unwrap()
    }

    fn local_pd_client_port(&self, keyspace_id: u32) -> u16 {
        self.config.base_port + keyspace_id as u16
    }

    fn local_pd_peer_port(&self, keyspace_id: u32) -> u16 {
        self.config.base_port + 1000 + keyspace_id as u16
    }

    fn local_pd_peer_url(&self, keyspace_id: u32) -> String {
        local_proc_url(self.local_pd_peer_port(keyspace_id))
    }

    fn start_local_cdc(&self, keyspace_id: u32, cdc_addr: &str, pd_url: &str) -> Child {
        let data_dir = self.data_dir.join(format!("cdc-{keyspace_id}"));
        let log_file = self.data_dir.join(format!("cdc-{keyspace_id}.log"));
        let mut cmd = Command::new(&self.config.cdc_bin_path);
        cmd.arg("server")
            .arg(format!("--addr={}", cdc_addr))
            .arg(format!("--log-file={}", log_file.display()))
            .arg(format!("--data-dir={}", data_dir.display()))
            .arg(format!("--pd={}", pd_url));
        info!("start cdc-server"; "cmd" => ?cmd);
        cmd.spawn().unwrap()
    }

    fn local_cdc_server_port(&self, keyspace_id: u32) -> u16 {
        self.config.base_port + 2000 + keyspace_id as u16
    }

    fn local_cdc_server_addr(&self, keyspace_id: u32) -> String {
        format!("127.0.0.1:{}", self.local_cdc_server_port(keyspace_id))
    }

    fn start_local_tidb(&self, keyspace_id: u32) -> Child {
        let mut cmd = Command::new(&self.config.tidb_bin_path);
        let path = self.data_dir.join(format!("tidb-{keyspace_id}"));
        let log_file = self.data_dir.join(format!("tidb-{keyspace_id}.log"));
        cmd.arg(format!("--P={}", self.local_tidb_port(keyspace_id)))
            .arg(format!("--log-file={}", log_file.display()))
            .arg(format!("--path={}", path.display()))
            .arg(format!(
                "--status={}",
                self.local_tidb_status_port(keyspace_id)
            ));
        info!("start tidb-server"; "cmd" => ?cmd);
        cmd.spawn().unwrap()
    }

    fn local_tidb_port(&self, keyspace_id: u32) -> u16 {
        self.config.base_port + 3000 + keyspace_id as u16
    }

    fn local_tidb_status_port(&self, keyspace_id: u32) -> u16 {
        self.config.base_port + 4000 + keyspace_id as u16
    }
}

fn build_request_range(request: &ChangeDataRequest) -> (Vec<u8>, Vec<u8>) {
    let mut encoded_start_key = request.get_start_key();
    let start_key = decode_bytes(&mut encoded_start_key, false).unwrap_or_default();
    let end_key = if request.get_end_key().is_empty() {
        GLOBAL_SHARD_END_KEY.to_vec()
    } else {
        let mut encoded_end_key = request.get_end_key();
        decode_bytes(&mut encoded_end_key, false).unwrap_or_default()
    };
    (start_key, end_key)
}

fn build_request_range_for_keyspace(
    keyspace_id: u32,
    request: &ChangeDataRequest,
) -> (Vec<u8>, Vec<u8>) {
    let (start_key, end_ekey) = build_request_range(request);
    let mut prepended_start_key = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
    prepended_start_key.extend_from_slice(&start_key);
    let mut prepended_end_key = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
    prepended_end_key.extend_from_slice(&end_ekey);
    (prepended_start_key, prepended_end_key)
}

fn new_task_pd_client(pd_url: String) -> Arc<RpcClient> {
    let sec_mgr = Arc::new(SecurityManager::new(&SecurityConfig::default()).unwrap());
    Arc::new(RpcClient::new(&pd_client::Config::new(vec![pd_url]), None, sec_mgr).unwrap())
}

fn keyspace_prefix_len(keyspace_id: u32) -> usize {
    if keyspace_id > 0 {
        KEYSPACE_PREFIX_LEN
    } else {
        0
    }
}

fn local_proc_addr(port: u16) -> String {
    format!("127.0.0.1:{}", port)
}

fn local_proc_url(port: u16) -> String {
    format!("http://{}", local_proc_addr(port))
}

const PD_CONFIG: &str = r#"
[replication]
max-replicas = 1
"#;
