use std::{net::SocketAddr, path::Path, str::FromStr, sync::Arc, time::Duration};

use cloud_server::TikvServer;
use grpcio::{
    ChannelBuilder, DuplexSink, EnvBuilder, Environment, RequestStream, RpcContext, ServerBuilder,
};
use kvengine::dfs::Dfs;
use kvproto::cdcpb::{create_change_data, ChangeData, ChangeDataEvent, ChangeDataRequest};
use native_br::common::get_latest_backup_meta;
use security::SecurityConfig;
use tikv::config::TikvConfig;
use tikv_util::{sys::SysQuota, thd_name};

use crate::{merged_rfengine::MergedRfEngine, rep_engine::ReplicationEngine, ReplicationContext};

pub struct ReplicationWorker {
    ctx: ReplicationContext,
    cluster_id: u64,
    rep_engine: ReplicationEngine,
    grpc_server: grpcio::Server,
}

impl ReplicationWorker {
    pub fn new(ctx: ReplicationContext) -> Self {
        let cluster_id = ctx.pd.get_cluster_id().unwrap();
        let runtime = ctx.fs.get_runtime();
        let cluster_backup_meta = runtime
            .block_on(get_latest_backup_meta(&ctx.fs, cluster_id))
            .unwrap();
        let merged_rfengine = MergedRfEngine::new(ctx.clone(), cluster_backup_meta);
        let rep_engine = ReplicationEngine::new(ctx.clone(), merged_rfengine);

        let env = Arc::new(
            EnvBuilder::new()
                .cq_count(SysQuota::cpu_cores_quota() as usize)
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
        let addr = SocketAddr::from_str(&ctx.config.grpc_address).unwrap();
        let cdc_service = CdcService::new(ctx.clone(), env.clone());
        let security_mgr = cdc_service.ctx.pd.get_security_mgr();
        let sb = ServerBuilder::new(env)
            .channel_args(channel_args)
            .register_service(create_change_data(cdc_service));
        let sb = security_mgr.bind(sb, &addr.ip().to_string(), addr.port());
        let grpc_server = sb.build().unwrap();
        Self {
            ctx,
            cluster_id,
            rep_engine,
            grpc_server,
        }
    }

    pub fn start_cdc_service(&self) {}

    fn generate_store_config(path: &Path, security: SecurityConfig, store_id: u64) -> TikvConfig {
        let (store_path, rf_engine_path) = (
            path.join(store_id.to_string()),
            path.join(store_id.to_string()).join("raft"),
        );
        let mut config = TikvConfig::default();
        config.storage.data_dir = store_path.to_str().unwrap().to_string();
        config.raft_store.raftdb_path = rf_engine_path.to_str().unwrap().to_string();
        config.rocksdb.max_background_jobs = 2;
        config.rocksdb.max_sub_compactions = 1;
        config.security = security;
        config.raft_engine.enable = false;
        config.rfengine.lightweight_backup = false;
        TikvServer::init_config(config).get_current()
    }

    fn replicate_snapshot_data(backup_name: String) -> crate::Result<()> {
        // ...
        Ok(())
    }

    fn replicate_incremental_data(backup_name: String) -> crate::Result<()> {
        // ...
        Ok(())
    }
}

#[derive(Clone)]
struct CdcService {
    ctx: ReplicationContext,
    env: Arc<Environment>,
}

impl CdcService {
    fn new(ctx: ReplicationContext, env: Arc<Environment>) -> Self {
        Self { ctx, env }
    }
}

impl ChangeData for CdcService {
    fn event_feed(
        &mut self,
        ctx: RpcContext<'_>,
        _stream: RequestStream<ChangeDataRequest>,
        sink: DuplexSink<ChangeDataEvent>,
    ) {
    }
}
