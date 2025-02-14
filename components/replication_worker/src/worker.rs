use std::{
    collections::{HashMap, HashSet},
    fs, mem,
    net::SocketAddr,
    path::PathBuf,
    process::{Child, Command},
    str::FromStr,
    sync::{mpsc::RecvTimeoutError, Arc, RwLock},
    thread::sleep,
    time::Duration,
};

use bytes::BufMut;
use cdc::{CdcEvent, Conn, ConnId, Downstream};
use futures::executor::block_on;
use grpcio::{ChannelBuilder, EnvBuilder, ServerBuilder};
use grpcio_health::{create_health, HealthService, ServingStatus};
use hyper::http;
use kvengine::dfs::{Dfs, S3Fs};
use kvproto::{
    cdcpb::{
        create_change_data, ChangeDataRequest, Event, EventEntries, EventLogType, EventRow,
        ResolvedTs,
    },
    metapb,
    metapb::{NodeState, RegionEpoch},
    pdpb::StoreStats,
    tikvpb::create_tikv,
};
use merged_engine::{MergedEngine, MergedEngineConfig, MergedEngineContext};
use native_br::common::{get_latest_backup_meta, send_request_to_store};
use pd_client::{PdClient, RegionStat};
use resolved_ts::Resolver;
use rfengine::RfEngine;
use rfstore::store::{ApplyContext, ApplyObserver};
use security::SecurityConfig;
use serde_derive::{Deserialize, Serialize};
use tikv_util::{codec, info, thd_name, time::Instant, try_opt, warn, HandyRwLock};
use txn_types::TimeStamp;

use crate::{
    apply_observer::{CdcApplyObserver, RegionEvents},
    CdcMsg, ReplicationConfig, ReplicationService, ReplicationTask,
};

struct TaskContext {
    task: ReplicationTask,
    pd_process: Child,
    pd_client: Arc<dyn PdClient>,
    pd_addr: String,
    cdc_process: Child,
    // used for test.
    tidb_process: Option<Child>,
    resolver: Resolver,
}

struct RegionChange {
    conn_id: ConnId,
    request_id: u64,
    rows: Vec<EventRow>,
}

impl RegionChange {
    fn new(conn_id: ConnId, request_id: u64) -> Self {
        Self {
            conn_id,
            request_id,
            rows: vec![],
        }
    }
}

struct ConnCtx {
    conn: Conn,
    regions: HashMap<u64, u64>, // region_id -> request_id
}

impl ConnCtx {
    fn new(conn: Conn) -> Self {
        Self {
            conn,
            regions: HashMap::new(),
        }
    }
}

pub struct ReplicationWorker {
    data_dir: PathBuf,
    ctx: MergedEngineContext,
    config: ReplicationConfig,
    merged_engine: MergedEngine,
    grpc_server: Option<grpcio::Server>,

    tasks: HashMap<u32, TaskContext>,

    conns: HashMap<ConnId, ConnCtx>,

    tx: tikv_util::mpsc::Sender<CdcMsg>,
    rx: tikv_util::mpsc::Receiver<CdcMsg>,

    apply_ctx: ApplyContext,

    region_changes: HashMap<u64, RegionChange>,
    region_to_keyspace: HashMap<u64, u32>,
    registered: Arc<RwLock<HashSet<u64>>>,

    last_update_time: TimeStamp,
    modified_regions: HashSet<u64>,
}

impl ReplicationWorker {
    pub fn new(
        pd: Arc<dyn PdClient>,
        fs: Arc<S3Fs>,
        data_dir: String,
        security: SecurityConfig,
        config: ReplicationConfig,
    ) -> Self {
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
        let merged_engine = MergedEngine::new(ctx.clone(), cluster_backup);
        let mut apply_ctx = ApplyContext::new(merged_engine.get_kv(), None);
        let (tx, rx) = tikv_util::mpsc::unbounded();
        let registered = Arc::new(RwLock::new(HashSet::new()));
        let apply_observer =
            CdcApplyObserver::new(merged_engine.get_kv(), tx.clone(), registered.clone());
        apply_ctx.set_apply_observer(Box::new(apply_observer));
        let mut worker = Self {
            data_dir,
            config,
            ctx,
            merged_engine,
            grpc_server: None,
            tasks: HashMap::new(),
            conns: Default::default(),
            tx: tx.clone(),
            rx,
            apply_ctx,
            region_changes: Default::default(),
            registered,
            region_to_keyspace: Default::default(),
            last_update_time: backup_ts,
            modified_regions: Default::default(),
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
        worker
    }

    pub fn scheduler(&self) -> tikv_util::mpsc::Sender<CdcMsg> {
        self.tx.clone()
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
            self.send_events();
            self.maybe_update_merged_engine();
        }
    }

    fn handle_msg(&mut self, msg: CdcMsg) -> cdc::Result<()> {
        match msg {
            CdcMsg::NewTask(task) => self.handle_new_task(task),
            CdcMsg::OpenConn(conn) => self.handle_open_conn(conn),
            CdcMsg::Register { request, conn_id } => {
                self.handle_register(request, conn_id);
            }
            CdcMsg::Deregister(conn_id) => {
                self.handle_deregister(conn_id);
            }
            CdcMsg::Applied {
                region_id,
                region_events,
            } => {
                self.handle_applied(region_id, region_events)?;
                self.modified_regions.insert(region_id);
            }
        }
        Ok(())
    }

    fn handle_new_task(&mut self, task: ReplicationTask) {
        if !self.tasks.contains_key(&task.keyspace_id) {
            self.tasks
                .insert(task.keyspace_id, self.new_task_process(&task));
        }
        let task_process = self.tasks.get_mut(&task.keyspace_id).unwrap();
        Self::report_store_to_pd(&task_process.pd_client, self.ctx.config.merged_store_id);
        let keyspace_region_ids = self.merged_engine.get_keyspace_regions(task.keyspace_id);
        let raft = self.merged_engine.get_raft();
        for region_id in keyspace_region_ids {
            Self::report_region_to_pd(&raft, &task_process.pd_client, region_id);
        }
        let client = self
            .ctx
            .pd
            .get_security_mgr()
            .http_client(hyper::Client::builder())
            .unwrap();
        let cdc_addr = self.local_cdc_server_addr(task.keyspace_id);
        let new_cdc_task_uri = format!("http://{}/api/v2/changefeeds", cdc_addr);
        let new_cdc_task_body = format!(
            r#"{{
                "sink_uri": "{}",
                "changefeed_id": "simple-replication-task"
            }}"#,
            self.local_tidb_sink_uri(task.keyspace_id),
        );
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
        info!("got response on create new cdc task");
        if resp.status() != 200 {
            let body = block_on(hyper::body::to_bytes(resp.into_body())).unwrap();
            warn!(
                "create new cdc task failed {}",
                String::from_utf8_lossy(&body)
            );
        }
    }

    fn handle_open_conn(&mut self, conn: Conn) {
        let conn_id = conn.get_id();
        let conn_ctx = ConnCtx::new(conn);
        self.conns.insert(conn_id, conn_ctx);
    }

    fn handle_register(&mut self, request: ChangeDataRequest, conn_id: ConnId) {
        let region_id = request.region_id;
        self.region_changes.insert(
            region_id,
            RegionChange::new(conn_id, request.get_request_id()),
        );
        let conn_ctx = self.conns.get_mut(&conn_id).unwrap();
        conn_ctx.regions.insert(region_id, request.get_request_id());
        self.modified_regions.insert(request.region_id);
        let mut guard = self.registered.wl();
        guard.insert(region_id);
    }

    fn handle_deregister(&mut self, conn_id: ConnId) {
        self.conns.remove(&conn_id);
        if let Some(conn_ctx) = self.conns.remove(&conn_id) {
            let mut guard = self.registered.wl();
            for (region_id, _) in conn_ctx.regions {
                self.region_changes.remove(&region_id);
                self.region_to_keyspace.remove(&region_id);
                self.modified_regions.remove(&region_id);
                guard.remove(&region_id);
            }
        }
    }

    fn handle_applied(
        &mut self,
        region_id: u64,
        mut region_events: RegionEvents,
    ) -> cdc::Result<()> {
        if let Some(region_change) = self.region_changes.get_mut(&region_id) {
            region_change
                .rows
                .extend(mem::take(&mut region_events.rows));
            let task_ctx = self.get_task_ctx_by_region_id(region_id);
            for (track_key, start_ts) in region_events.tracked_locks {
                if start_ts == 0 {
                    task_ctx.resolver.untrack_lock(&track_key, None);
                } else {
                    task_ctx
                        .resolver
                        .track_lock(start_ts.into(), track_key, None);
                }
            }
            self.modified_regions.insert(region_id);
        }
        Ok(())
    }

    fn get_keyspace_id(&mut self, region_id: u64) -> u32 {
        self.region_to_keyspace
            .entry(region_id)
            .or_insert_with(|| {
                let shard = self.merged_engine.get_kv().get_shard(region_id).unwrap();
                shard.keyspace_id
            })
            .clone()
    }

    fn get_task_ctx_by_region_id(&mut self, region_id: u64) -> &mut TaskContext {
        let keyspace_id = self.get_keyspace_id(region_id);
        self.tasks.get_mut(&keyspace_id).unwrap()
    }

    fn send_events(&mut self) {
        let new_min_ts = block_on(self.ctx.pd.get_tso()).unwrap();
        for task in self.tasks.values_mut() {
            task.resolver.resolve(new_min_ts);
        }
        let mut resolved_ts_events: HashMap<ConnId, Vec<u64>> = HashMap::new();
        for region_id in self.modified_regions.drain() {
            let region_change = self.region_changes.get_mut(&region_id).unwrap();
            let rows = mem::take(&mut region_change.rows);
            let mut event = Event::default();
            event.set_region_id(region_id);
            event.set_request_id(region_change.request_id);
            let mut entries = EventEntries::new();
            entries.set_entries(rows.into());
            event.set_entries(entries);
            info!("send event {:?}", event);
            let conn_ctx = self.conns.get(&region_change.conn_id).unwrap();
            conn_ctx.conn.get_sink()
                .unbounded_send(CdcEvent::Event(event), false)
                .unwrap();
            let resolved_ts_regions = resolved_ts_events.entry(region_change.conn_id).or_default();
            resolved_ts_regions.push(region_id);
        }
        for (conn_id, region_ids) in resolved_ts_events {
            let &first_region = region_ids.first().unwrap();
            let task_ctx = self.get_task_ctx_by_region_id(first_region);
            let ts = task_ctx.resolver.resolved_ts();
            let conn_ctx = self.conns.get(&conn_id).unwrap();
            let mut resolved_ts = ResolvedTs::default();
            let &first_region = region_ids.first().unwrap();
            let &request_id = conn_ctx.regions.get(&first_region).unwrap();
            resolved_ts.set_regions(region_ids);
            resolved_ts.set_request_id(request_id);
            resolved_ts.set_ts(ts.into_inner());
            info!("send resolved ts {:?}", resolved_ts);
            conn_ctx.conn.get_sink()
                .unbounded_send(CdcEvent::ResolvedTs(resolved_ts), false)
                .unwrap();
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
        self.merged_engine.sync_merged().unwrap();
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
        let mut region_local_state =
            rfstore::store::load_last_peer_state(&raft, region_id).unwrap();
        let mut region = region_local_state.take_region();
        region.set_start_key(Self::trim_keyspace_prefix(region.get_start_key()));
        region.set_end_key(Self::trim_keyspace_prefix(region.get_end_key()));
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

    fn new_task_process(&self, task: &ReplicationTask) -> TaskContext {
        let pd_process = self.start_local_pd(task.keyspace_id);
        let pd_addr = self.local_pd_client_addr(task.keyspace_id);
        let pd_cfg = pd_client::Config::new(vec![pd_addr.clone()]);
        let pd_client = Arc::new(
            pd_client::RpcClient::new(&pd_cfg, None, self.ctx.pd.get_security_mgr()).unwrap(),
        );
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
        let cdc_process = self.start_local_cdc(task.keyspace_id);
        let tidb_process = self.start_local_tidb(task.keyspace_id);
        TaskContext {
            task: task.clone(),
            pd_process,
            pd_client,
            pd_addr,
            cdc_process,
            tidb_process: Some(tidb_process),
            resolver: Resolver::new(0),
        }
    }

    fn start_local_pd(&self, keyspace_id: u32) -> Child {
        let name = format!("pd-{}", keyspace_id);
        let data_dir = self.data_dir.join(&name);
        fs::create_dir_all(&data_dir).unwrap();
        let log_file = self.data_dir.join(format!("{}.log", name));
        let initial_cluster = format!("pd={}", self.local_pd_peer_addr(keyspace_id));
        let config_file = self.data_dir.join(format!("{}.toml", name));
        fs::write(&config_file, PD_CONFIG).unwrap();
        let mut cmd = Command::new(&self.config.pd_bin_path);
        cmd.arg("--name=pd")
            .arg(format!("--data-dir={}", data_dir.display()))
            .arg(format!("--log-file={}", log_file.display()))
            .arg(format!(
                "--client-urls={}",
                self.local_pd_client_addr(keyspace_id)
            ))
            .arg(format!(
                "--peer-urls={}",
                self.local_pd_peer_addr(keyspace_id)
            ))
            .arg(format!("--initial-cluster={}", initial_cluster))
            .arg(format!("--config={}", config_file.display()));
        info!("start pd-server"; "cmd" => ?cmd);
        cmd.spawn().unwrap()
    }

    fn local_pd_client_port(&self, keyspace_id: u32) -> u16 {
        self.config.base_port + keyspace_id as u16
    }

    fn local_pd_client_addr(&self, keyspace_id: u32) -> String {
        format!(
            "http://127.0.0.1:{}",
            self.local_pd_client_port(keyspace_id)
        )
    }

    fn local_pd_peer_port(&self, keyspace_id: u32) -> u16 {
        self.config.base_port + 1000 + keyspace_id as u16
    }

    fn local_pd_peer_addr(&self, keyspace_id: u32) -> String {
        format!("http://127.0.0.1:{}", self.local_pd_peer_port(keyspace_id))
    }

    fn start_local_cdc(&self, keyspace_id: u32) -> Child {
        let data_dir = self.data_dir.join(format!("cdc-{keyspace_id}"));
        let log_file = self.data_dir.join(format!("cdc-{keyspace_id}.log"));
        let mut cmd = Command::new(&self.config.cdc_bin_path);
        cmd.arg("server")
            .arg(format!(
                "--addr={}",
                self.local_cdc_server_addr(keyspace_id)
            ))
            .arg(format!("--log-file={}", log_file.display()))
            .arg(format!("--data-dir={}", data_dir.display()))
            .arg(format!("--pd={}", self.local_pd_client_addr(keyspace_id)));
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
        cmd.arg("server")
            .arg(format!("--P={}", self.local_tidb_port(keyspace_id)))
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

    fn local_tidb_sink_uri(&self, keyspace_id: u32) -> String {
        format!(
            "mysql://root@127.0.0.1:{}/",
            // self.local_tidb_port(keyspace_id)
            3306
        )
    }

    fn local_tidb_status_port(&self, keyspace_id: u32) -> u16 {
        self.config.base_port + 4000 + keyspace_id as u16
    }
}

const PD_CONFIG: &str = r#"
[replication]
max-replicas = 1
"#;
