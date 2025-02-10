// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

mod runner;

use std::{
    borrow::Cow,
    collections::HashMap,
    fmt::format,
    fs,
    io::Read,
    net::SocketAddr,
    path::PathBuf,
    process::{Child, Command},
    str::FromStr,
    sync::Arc,
    thread::sleep,
    time::Duration,
};

use api_version::{api_v2::KEYSPACE_PREFIX_LEN, ApiV2};
use bytes::{Buf, Bytes, BytesMut};
use cdc::{Conn, ConnId, Downstream, MemoryQuota, Task};
use futures::{executor::block_on, future, SinkExt, TryFutureExt, TryStreamExt};
use grpcio::{
    ChannelBuilder, DuplexSink, EnvBuilder, RequestStream, RpcContext, RpcStatus, RpcStatusCode,
    ServerBuilder, UnarySink, WriteFlags,
};
use grpcio_health::{create_health, HealthService, ServingStatus};
use hyper::http;
use kvengine::{
    dfs::{Dfs, S3Fs},
    Shard, LOCK_CF, WRITE_CF,
};
use kvproto::{
    cdcpb::{create_change_data, ChangeDataEvent, ChangeDataRequest},
    cdcpb_grpc::ChangeData,
    errorpb::{EpochNotMatch, RegionNotFound},
    kvrpcpb::{GetRequest, GetResponse, KeyError, ScanRequest, ScanResponse},
    metapb,
    metapb::{NodeState, RegionEpoch},
    pdpb::StoreStats,
    tikvpb::create_tikv,
    tikvpb_grpc::Tikv,
};
use merged_engine::{MergedEngine, MergedEngineConfig, MergedEngineContext};
use native_br::common::get_latest_backup_meta;
use pd_client::{PdClient, RegionStat};
use resolved_ts::Resolver;
use rfengine::RfEngine;
use security::{SecurityConfig, SecurityManager};
use serde_derive::{Deserialize, Serialize};
use tidb_query_datatype::codec::table::encode_row_key_prefix;
use tikv::storage::{errors::extract_key_error, txn::check_locks};
use tikv_util::{codec, error, info, thd_name, warn};
use txn_types::{Key, Lock, TsSet};

#[derive(Clone, Debug)]
pub struct ReplicationTask {
    pub keyspace_id: u32,
    pub start_ts: u64,
}

impl ReplicationTask {
    pub fn new(keyspace_id: u32, start_ts: u64) -> Self {
        ReplicationTask {
            keyspace_id,
            start_ts,
        }
    }
}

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

pub struct ReplicationWorker {
    data_dir: PathBuf,
    ctx: MergedEngineContext,
    config: ReplicationConfig,
    merged_engine: MergedEngine,
    grpc_server: Option<grpcio::Server>,

    tasks: HashMap<u32, TaskContext>,

    tx: tikv_util::mpsc::Sender<CdcMsg>,
    rx: tikv_util::mpsc::Receiver<CdcMsg>,
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug, Default)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct ReplicationConfig {
    pub grpc_addr: String,
    // used for local mode.
    pub pd_bin_path: String,
    pub cdc_bin_path: String,
    pub base_port: u16,

    // used for test.
    pub tidb_bin_path: String,

    // used for k8s mode.
    pub pd_sts_name: String,
    pub cdc_sts_name: String,

    pub merged_engine: MergedEngineConfig,
}

impl ReplicationConfig {
    pub fn override_from_env(&mut self) {
        Self::env_or_default("PD_BIN", &mut self.pd_bin_path);
        Self::env_or_default("CDC_BIN", &mut self.cdc_bin_path);
        Self::env_or_default("TIDB_BIN", &mut self.tidb_bin_path);
        Self::env_or_default("PD_STS_NAME", &mut self.pd_sts_name);
        Self::env_or_default("CDC_STS_NAME", &mut self.cdc_sts_name);
    }

    fn env_or_default(name: &str, val: &mut String) {
        if let Ok(v) = std::env::var(name) {
            *val = v;
        }
    }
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
        let merged_engine = MergedEngine::new(ctx.clone(), cluster_backup);
        let (tx, rx) = tikv_util::mpsc::unbounded();
        let mut worker = Self {
            data_dir,
            config,
            ctx,
            merged_engine,
            grpc_server: None,
            tasks: HashMap::new(),
            tx: tx.clone(),
            rx,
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

    pub fn handle_new_task(&mut self, task: ReplicationTask) {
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

pub enum CdcMsg {
    NewTask(ReplicationTask),
    OpenConn(cdc::Conn),
    Register {
        request: ChangeDataRequest,
        downstream: Downstream,
        conn_id: ConnId,
        version: semver::Version,
    },
    Deregister(ConnId),
}

#[derive(Clone)]
struct ReplicationService {
    kv: kvengine::Engine,
    scheduler: tikv_util::mpsc::Sender<CdcMsg>,
    memory_quota: MemoryQuota,
}

impl ReplicationService {
    pub fn new(kv: kvengine::Engine, scheduler: tikv_util::mpsc::Sender<CdcMsg>) -> Self {
        Self {
            kv,
            scheduler,
            memory_quota: MemoryQuota::new(1024 * 1024 * 1024),
        }
    }

    fn prepend_keyspace_prefix(shard: &Shard, req_key: &[u8]) -> Option<Bytes> {
        if req_key.is_empty() {
            None
        } else {
            let mut outer_req_key = ApiV2::get_keyspace_prefix_by_id(shard.keyspace_id);
            outer_req_key.extend_from_slice(req_key);
            Some(outer_req_key.into())
        }
    }
}

static CDC_CHANNEL_CAPACITY: usize = 128;

impl ChangeData for ReplicationService {
    fn event_feed(
        &mut self,
        ctx: RpcContext<'_>,
        stream: RequestStream<ChangeDataRequest>,
        mut sink: DuplexSink<ChangeDataEvent>,
    ) {
        let (event_sink, mut event_drain) =
            cdc::channel(CDC_CHANNEL_CAPACITY, self.memory_quota.clone());
        let peer = ctx.peer();
        let conn = Conn::new(event_sink, peer);
        let conn_id = conn.get_id();

        if let Err(status) = self.scheduler.send(CdcMsg::OpenConn(conn)).map_err(|e| {
            RpcStatus::with_message(RpcStatusCode::INVALID_ARGUMENT, format!("{:?}", e))
        }) {
            error!("cdc connection initiate failed"; "error" => ?status);
            ctx.spawn(
                sink.fail(status)
                    .unwrap_or_else(|e| error!("cdc failed to send error"; "error" => ?e)),
            );
            return;
        }

        let peer = ctx.peer();
        let scheduler = self.scheduler.clone();
        let recv_req = stream.try_for_each(move |request| {
            let region_epoch = request.get_region_epoch().clone();
            let req_id = request.get_request_id();
            let req_kvapi = request.get_kv_api();
            let version = match semver::Version::parse(request.get_header().get_ticdc_version()) {
                Ok(v) => v,
                Err(e) => {
                    warn!("empty or invalid TiCDC version, please upgrading TiCDC";
                        "version" => request.get_header().get_ticdc_version(),
                        "error" => ?e);
                    semver::Version::new(0, 0, 0)
                }
            };
            let downstream = Downstream::new(
                peer.clone(),
                region_epoch,
                req_id,
                conn_id,
                req_kvapi,
                request.filter_loop,
            );
            let ret = scheduler
                .send(CdcMsg::Register {
                    request,
                    downstream,
                    conn_id,
                    version,
                })
                .map_err(|e| {
                    grpcio::Error::RpcFailure(RpcStatus::with_message(
                        RpcStatusCode::INVALID_ARGUMENT,
                        format!("{:?}", e),
                    ))
                });
            future::ready(ret)
        });

        let peer = ctx.peer();
        let scheduler = self.scheduler.clone();
        ctx.spawn(async move {
            let res = recv_req.await;
            // Unregister this downstream only.
            if let Err(e) = scheduler.send(CdcMsg::Deregister(conn_id)) {
                error!("cdc deregister failed"; "error" => ?e, "conn_id" => ?conn_id);
            }
            match res {
                Ok(()) => {
                    info!("cdc receive closed"; "downstream" => peer, "conn_id" => ?conn_id);
                }
                Err(e) => {
                    warn!("cdc receive failed"; "error" => ?e, "downstream" => peer, "conn_id" => ?conn_id);
                }
            }
        });

        let peer = ctx.peer();
        let scheduler = self.scheduler.clone();

        ctx.spawn(async move {
            #[cfg(feature = "failpoints")]
            sleep_before_drain_change_event().await;

            let res = event_drain.forward(&mut sink).await;
            // Unregister this downstream only.
            if let Err(e) = scheduler.send(CdcMsg::Deregister(conn_id)) {
                error!("cdc deregister failed"; "error" => ?e);
            }
            match res {
                Ok(_s) => {
                    info!("cdc send closed"; "downstream" => peer, "conn_id" => ?conn_id);
                    let _ = sink.close().await;
                }
                Err(e) => {
                    warn!("cdc send failed"; "error" => ?e, "downstream" => peer, "conn_id" => ?conn_id);
                }
            }
        });
        info!("cdc event feed started");
    }
}

impl Tikv for ReplicationService {
    fn kv_scan(&mut self, _ctx: RpcContext<'_>, req: ScanRequest, sink: UnarySink<ScanResponse>) {
        debug_assert!(!req.reverse);
        let mut resp = ScanResponse::default();
        let region_id = req.get_context().get_region_id();
        let region_version = req.get_context().get_region_epoch().get_version();
        let res = self.kv.get_shard_with_ver(region_id, region_version);
        if res.is_err() {
            let mut region_err = kvproto::errorpb::Error::default();
            let epoch_not_match = EpochNotMatch::default();
            region_err.set_epoch_not_match(epoch_not_match);
            resp.set_region_error(region_err);
            sink.success(resp);
            return;
        }
        let shard = res.unwrap();
        let outer_start_key = Self::prepend_keyspace_prefix(&shard, req.get_start_key())
            .unwrap_or_else(|| shard.outer_start.clone());
        let outer_end_key = Self::prepend_keyspace_prefix(&shard, req.get_end_key())
            .unwrap_or_else(|| shard.outer_end.clone());
        let read_ts = Some(req.get_version());
        let snap_access = shard.new_snap_access();
        // TODO: handle locks.
        let mut iter = snap_access.new_iterator(WRITE_CF, false, false, read_ts, false);
        iter.set_range(outer_start_key, outer_end_key);
        let mut kv_pairs = vec![];
        let keyspace_prefix_len = ApiV2::get_keyspace_prefix_by_id(shard.keyspace_id).len();
        while iter.valid() {
            if kv_pairs.len() == req.get_limit() as usize {
                break;
            }
            let mut kv_pair = kvproto::kvrpcpb::KvPair::default();
            let key = iter.key();
            // trim keyspace prefix.
            kv_pair.set_key((&key[keyspace_prefix_len..]).to_vec());
            let val = iter.val();
            if val.is_empty() {
                continue;
            }
            kv_pair.set_value(val.to_vec());
            kv_pairs.push(kv_pair);
            iter.next();
        }
        resp.set_pairs(kv_pairs.into());
        sink.success(resp);
        info!("served scan request");
    }

    fn kv_get(&mut self, ctx: RpcContext<'_>, req: GetRequest, sink: UnarySink<GetResponse>) {
        let mut resp = GetResponse::default();
        let region_id = req.get_context().get_region_id();
        let region_version = req.get_context().get_region_epoch().get_version();
        let res = self.kv.get_shard_with_ver(region_id, region_version);
        if res.is_err() {
            let mut region_err = kvproto::errorpb::Error::default();
            let epoch_not_match = EpochNotMatch::default();
            region_err.set_epoch_not_match(epoch_not_match);
            resp.set_region_error(region_err);
            sink.success(resp);
            return;
        }
        let shard = res.unwrap();
        let snap_access = shard.new_snap_access();
        let key = Self::prepend_keyspace_prefix(&shard, req.get_key()).unwrap();
        // TODO: handle locks.
        let item = snap_access.get(WRITE_CF, &key, req.get_version());
        if !item.get_value().is_empty() {
            resp.set_value(item.get_value().to_vec());
        } else {
            resp.set_not_found(true);
        }
        sink.success(resp);
    }
}
