// Copyright 2016 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2023 PingCAP, Inc.

use std::{
    error::Error as StdError,
    ffi::CString,
    io::Error as IoError,
    net::{AddrParseError, IpAddr, SocketAddr},
    result,
    str::FromStr,
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use api_version::KvFormat;
use engine_traits::Error as EngineTraitError;
use futures::{channel::oneshot::Canceled, compat::Stream01CompatExt, stream::StreamExt};
use grpcio::{
    ChannelBuilder,
    CompressionLevel::{
        GRPC_COMPRESS_LEVEL_HIGH, GRPC_COMPRESS_LEVEL_LOW, GRPC_COMPRESS_LEVEL_NONE,
    },
    Environment, Error as GrpcError, ResourceQuota, Server as GrpcServer, ServerBuilder,
};
use grpcio_health::create_health;
use health_controller::HealthController;
use hyper::Error as HttpError;
use kvproto::tikvpb::*;
use openssl::error::ErrorStack as OpenSslError;
use pd_client::Error as PdError;
use protobuf::ProtobufError;
use rfstore::{Error as RaftServerError, router::RaftStoreRouter, store::CheckLeaderTask};
use security::SecurityManager;
use thiserror::Error;
use tikv::{
    coprocessor::Endpoint,
    read_pool::ReadPool,
    server::{
        Config, Proxy, config::GrpcCompressionType, load_statistics::*,
        metrics::SERVER_INFO_GAUGE_VEC, resolve::StoreAddrResolver, rpc_serde::RpcSerdeLimiter,
    },
    storage::{
        Error as StorageError, Storage, kv::Error as EngineError, lock_manager::LockManager,
    },
    tikv_build_version,
};
use tikv_util::{
    Either,
    codec::Error as CodecError,
    config::VersionTrack,
    sys::thread::{GRPC_RAFT_THREAD, GRPC_SERVER_THREAD, ThreadBuildWrapper},
    timer::GLOBAL_TIMER_HANDLE,
    worker::Scheduler,
    yatp_pool::ScalableTokioRuntime,
};
use tokio::runtime::{Builder as RuntimeBuilder, Handle as RuntimeHandle, Runtime};
use tokio_timer::timer::Handle;

use super::{
    raft_client::{ConnectionBuilder, RaftClient},
    transport::ServerTransport,
};
use crate::{
    RaftKv,
    service::{KvService, create_request_decoder_service},
};

const LOAD_STATISTICS_SLOTS: usize = 4;
const LOAD_STATISTICS_INTERVAL: Duration = Duration::from_millis(100);
pub const READPOOL_NORMAL_THREAD_PREFIX: &str = "store-read-norm";
pub const STATS_THREAD_PREFIX: &str = "transport-stats";

/// kvproto's private method descriptors identify the two Raft transport RPCs.
const RAFT_METHODS: &[&str] = &["/tikvpb.Tikv/Raft", "/tikvpb.Tikv/BatchRaft"];

fn duration_to_i32_ms(duration: Duration) -> Option<i32> {
    let ms = duration.as_millis();
    if ms == 0 {
        return None;
    }
    Some(ms.min(i32::MAX as u128) as i32)
}

#[derive(Debug, Error)]
pub enum Error {
    #[error("{0:?}")]
    Other(#[from] Box<dyn StdError + Sync + Send>),

    // Following is for From other errors.
    #[error("{0:?}")]
    Io(#[from] IoError),

    #[error("{0}")]
    Protobuf(#[from] ProtobufError),

    #[error("{0:?}")]
    Grpc(#[from] GrpcError),

    #[error("{0:?}")]
    Codec(#[from] CodecError),

    #[error("{0:?}")]
    AddrParse(#[from] AddrParseError),

    #[error("{0:?}")]
    RaftServer(Box<RaftServerError>),

    #[error("{0:?}")]
    Engine(#[from] EngineError),

    #[error("{0:?}")]
    EngineTrait(#[from] EngineTraitError),

    #[error("{0:?}")]
    Storage(#[from] StorageError),

    #[error("{0:?}")]
    Pd(#[from] PdError),

    #[error("failed to poll from mpsc receiver")]
    Sink,

    #[error("{0:?}")]
    RecvError(#[from] Canceled),

    #[error("{0:?}")]
    Http(#[from] HttpError),

    #[error("{0:?}")]
    OpenSsl(#[from] OpenSslError),

    #[error("{0:?}")]
    JsonCodec(#[from] serde_json::Error),

    #[error("{0:?}")]
    SecurityHttp(#[from] security::HttpClientError),
}

impl From<RaftServerError> for Error {
    fn from(e: RaftServerError) -> Self {
        Error::RaftServer(Box::new(e))
    }
}

pub type Result<T> = result::Result<T, Error>;

/// Owns the optional Raft completion queues and their batching load signal.
struct RaftGrpcEnv {
    env: Arc<Environment>,
    thread_load: Arc<ThreadLoadPool>,
}

/// The TiKV server
///
/// It hosts various internal components, including gRPC, the raftstore router
/// and a snapshot worker.
pub struct Server<T: RaftStoreRouter + 'static, S: StoreAddrResolver + 'static> {
    env: Arc<Environment>,
    raft_grpc: Option<RaftGrpcEnv>,
    /// A GrpcServer builder or a GrpcServer.
    ///
    /// If the listening port is configured, the server will be started lazily.
    builder_or_server: Option<Either<ServerBuilder, GrpcServer>>,
    grpc_mem_quota: ResourceQuota,
    local_addr: SocketAddr,
    // Transport.
    trans: ServerTransport<T, S>,
    _raft_router: T,

    // Currently load statistics is done in the thread.
    stats_pool: Option<Runtime>,
    grpc_thread_load: Arc<ThreadLoadPool>,
    read_pool: Option<ReadPool>,
    debug_thread_pool: Arc<Runtime>,
    scheduler_runtime: Option<ScalableTokioRuntime>,
    health_controller: HealthController,
    timer: Handle,
}

impl<T: RaftStoreRouter + Unpin, S: StoreAddrResolver + 'static> Server<T, S> {
    #[allow(clippy::too_many_arguments)]
    pub fn new<L: LockManager, F: KvFormat>(
        store_id: u64,
        cfg: &Arc<VersionTrack<Config>>,
        security_mgr: &Arc<SecurityManager>,
        storage: Storage<RaftKv, L, F>,
        mut copr: Endpoint<RaftKv>,
        raft_router: T,
        resolver: S,
        env: Arc<Environment>,
        raft_grpc_env: Option<Arc<Environment>>,
        read_pool: ReadPool,
        debug_thread_pool: Arc<Runtime>,
        check_leader_scheduler: Option<Scheduler<CheckLeaderTask>>,
        scheduler_runtime: Option<ScalableTokioRuntime>,
        health_controller: HealthController,
    ) -> Result<Self> {
        // A helper thread (or pool) for transport layer.
        let stats_pool = if cfg.value().stats_concurrency > 0 {
            Some(
                RuntimeBuilder::new_multi_thread()
                    .thread_name(STATS_THREAD_PREFIX)
                    .worker_threads(cfg.value().stats_concurrency)
                    .with_sys_hooks()
                    .build()
                    .unwrap(),
            )
        } else {
            None
        };
        let grpc_thread_load = Arc::new(ThreadLoadPool::with_threshold(
            cfg.value().heavy_load_threshold,
        ));
        let raft_grpc = raft_grpc_env.map(|env| RaftGrpcEnv {
            env,
            thread_load: Arc::new(ThreadLoadPool::with_threshold(
                cfg.value().heavy_load_threshold,
            )),
        });

        let health_feedback_interval = if cfg.value().health_feedback_interval.0.is_zero() {
            None
        } else {
            Some(cfg.value().health_feedback_interval.0)
        };
        let proxy = Proxy::new(security_mgr.clone(), &env, Arc::new(cfg.value().clone()));
        let serde_limiter = Arc::new(RpcSerdeLimiter::new(cfg.clone()));
        copr.set_remote_rpc_serde_limiter(serde_limiter.clone());
        let kv_service = KvService::new(
            store_id,
            storage,
            copr,
            raft_router.clone(),
            Arc::clone(&grpc_thread_load),
            cfg.value().enable_request_batch,
            proxy,
            check_leader_scheduler,
            health_controller.clone(),
            health_feedback_interval,
        );

        let addr = SocketAddr::from_str(&cfg.value().addr)?;
        let ip = format!("{}", addr.ip());
        let mem_quota = ResourceQuota::new(Some("ServerMemQuota"))
            .resize_memory(cfg.value().grpc_memory_pool_quota.0 as usize);

        // Best-effort algorithm selection: If the client doesn't support the specified
        // algorithm, the server may fall back to a different one or disable
        // compression entirely.
        //
        // This is a bit hacky to map Low and High to gzip and deflate respectively.
        // See CompressionAlgorithmForLevel in gRPC implementation for details.
        //
        // We cannot set default compression algorithm here, because it won't check
        // whether the client side supports the algorithm
        let compression_level = match cfg.value().grpc_compression_type {
            GrpcCompressionType::None => GRPC_COMPRESS_LEVEL_NONE,
            GrpcCompressionType::Deflate => GRPC_COMPRESS_LEVEL_HIGH,
            GrpcCompressionType::Gzip => GRPC_COMPRESS_LEVEL_LOW,
        };
        let mut channel_builder = ChannelBuilder::new(Arc::clone(&env))
            .stream_initial_window_size(cfg.value().grpc_stream_initial_window_size.0 as i32)
            .max_concurrent_stream(cfg.value().grpc_concurrent_stream)
            .max_receive_message_len(-1)
            .set_resource_quota(mem_quota.clone())
            .max_send_message_len(-1)
            .http2_max_ping_strikes(i32::MAX) // For pings without data from clients.
            .keepalive_time(cfg.value().grpc_keepalive_time.into())
            .keepalive_timeout(cfg.value().grpc_keepalive_timeout.into())
            .default_gzip_compression_level(cfg.value().grpc_gzip_compression_level)
            .default_compression_level(compression_level);
        if let Some(ms) = duration_to_i32_ms(cfg.value().grpc_connection_idle_time.0) {
            channel_builder = channel_builder
                .raw_cfg_int(CString::new("grpc.max_connection_idle_ms").unwrap(), ms);
        }
        let channel_args = channel_builder.build_args();
        let builder = {
            let mut sb = ServerBuilder::new(Arc::clone(&env))
                .channel_args(channel_args)
                .register_service(create_tikv(kv_service.clone()))
                .register_service(create_request_decoder_service(
                    kv_service,
                    cfg.clone(),
                    read_pool.handle(),
                    serde_limiter,
                ))
                .register_service(create_health(health_controller.get_grpc_health_service()));
            if let Some(raft_grpc) = &raft_grpc {
                sb = sb.route_methods(raft_grpc.env.clone(), RAFT_METHODS);
            }
            sb = security_mgr.bind(sb, &ip, addr.port());
            Either::Left(sb)
        };

        let (raft_client_env, raft_client_load) = match &raft_grpc {
            Some(raft_grpc) => (raft_grpc.env.clone(), raft_grpc.thread_load.clone()),
            None => (env.clone(), grpc_thread_load.clone()),
        };
        let conn_builder = ConnectionBuilder::new(
            raft_client_env,
            cfg.clone(),
            security_mgr.clone(),
            resolver,
            raft_router.clone(),
            raft_client_load,
        );
        let raft_client = RaftClient::new(conn_builder);
        let trans = ServerTransport::new(raft_client);

        let svr = Server {
            env: Arc::clone(&env),
            raft_grpc,
            builder_or_server: Some(builder),
            grpc_mem_quota: mem_quota,
            local_addr: addr,
            trans,
            _raft_router: raft_router,
            stats_pool,
            grpc_thread_load,
            read_pool: Some(read_pool),
            debug_thread_pool,
            scheduler_runtime,
            health_controller,
            timer: GLOBAL_TIMER_HANDLE.clone(),
        };

        Ok(svr)
    }

    pub fn get_debug_thread_pool(&self) -> &RuntimeHandle {
        self.debug_thread_pool.handle()
    }

    pub fn transport(&self) -> ServerTransport<T, S> {
        self.trans.clone()
    }

    pub fn env(&self) -> Arc<Environment> {
        self.env.clone()
    }

    pub fn get_grpc_mem_quota(&self) -> &ResourceQuota {
        &self.grpc_mem_quota
    }

    /// Register a gRPC service.
    /// Register after starting, it fails and returns the service.
    pub fn register_service(&mut self, svc: grpcio::Service) -> Option<grpcio::Service> {
        match self.builder_or_server.take() {
            Some(Either::Left(mut builder)) => {
                builder = builder.register_service(svc);
                self.builder_or_server = Some(Either::Left(builder));
                None
            }
            Some(server) => {
                self.builder_or_server = Some(server);
                Some(svc)
            }
            None => Some(svc),
        }
    }

    /// Build gRPC server and bind to address.
    pub fn build_and_bind(&mut self) -> Result<SocketAddr> {
        let sb = self.builder_or_server.take().unwrap().left().unwrap();
        let server = sb.build()?;
        let (host, port) = server.bind_addrs().next().unwrap();
        let addr = SocketAddr::new(IpAddr::from_str(host)?, port);
        self.local_addr = addr;
        self.builder_or_server = Some(Either::Right(server));
        Ok(addr)
    }

    /// Starts the TiKV server.
    /// Notice: Make sure call `build_and_bind` first.
    pub fn start(
        &mut self,
        _cfg: Arc<VersionTrack<Config>>,
        _security_mgr: Arc<SecurityManager>,
    ) -> Result<()> {
        let mut grpc_server = self.builder_or_server.take().unwrap().right().unwrap();
        info!("listening on addr"; "addr" => &self.local_addr);
        grpc_server.start();
        self.builder_or_server = Some(Either::Right(grpc_server));

        let mut grpc_load_stats = {
            let tl = Arc::clone(&self.grpc_thread_load);
            ThreadLoadStatistics::new(LOAD_STATISTICS_SLOTS, GRPC_SERVER_THREAD, tl)
        };
        let mut raft_grpc_load_stats = self.raft_grpc.as_ref().map(|raft_grpc| {
            let tl = Arc::clone(&raft_grpc.thread_load);
            ThreadLoadStatistics::new(LOAD_STATISTICS_SLOTS, GRPC_RAFT_THREAD, tl)
        });
        if let Some(ref p) = self.stats_pool {
            let mut delay = self
                .timer
                .interval(Instant::now(), LOAD_STATISTICS_INTERVAL)
                .compat();
            p.spawn(async move {
                while let Some(Ok(i)) = delay.next().await {
                    grpc_load_stats.record(i);
                    if let Some(stats) = raft_grpc_load_stats.as_mut() {
                        stats.record(i);
                    }
                }
            });
        };

        let startup_ts = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| Error::Other(box_err!("Clock may have gone backwards")))?
            .as_secs();

        SERVER_INFO_GAUGE_VEC
            .with_label_values(&[
                &("v".to_owned() + tikv_build_version()),
                option_env!("TIKV_BUILD_GIT_HASH").unwrap_or("None"),
            ])
            .set(startup_ts as i64);
        self.health_controller.set_is_serving(true);

        info!("TiKV is ready to serve");
        Ok(())
    }

    /// Stops the TiKV server.
    pub fn stop(&mut self) -> Result<()> {
        if let Some(Either::Right(mut server)) = self.builder_or_server.take() {
            server.shutdown();
        }
        if let Some(pool) = self.stats_pool.take() {
            pool.shutdown_background();
        }
        if let Some(read_pool) = self.read_pool.take() {
            read_pool.shutdown();
        }
        if let Some(mut runtime) = self.scheduler_runtime.take() {
            runtime.shutdown();
        }
        self.health_controller.set_is_serving(false);
        Ok(())
    }

    // Return listening address, this may only be used for outer test
    // to get the real address because we may use "127.0.0.1:0"
    // in test to avoid port conflict.
    pub fn listening_addr(&self) -> SocketAddr {
        self.local_addr
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::HashMap,
        ffi::CString,
        sync::{Arc, mpsc},
        thread,
        time::Duration,
    };

    use futures::{SinkExt, TryStreamExt, executor::block_on, future};
    use grpcio::{
        CallOption, ChannelBuilder, ClientStreamingSink, ConnectivityState, EnvBuilder,
        RequestStream, RpcContext, ServerBuilder, UnarySink, WriteFlags,
    };
    use grpcio_health::{HealthClient, create_health, proto::HealthCheckRequest};
    use health_controller::HealthController;
    use kvproto::{
        kvrpcpb::{GetRequest, GetResponse},
        raft_serverpb::{Done, RaftMessage},
        tikvpb::{BatchRaftMessage, Tikv, TikvClient, create_tikv},
    };
    use tikv_util::sys::thread::{GRPC_RAFT_THREAD, GRPC_SERVER_THREAD};

    use super::{RAFT_METHODS, duration_to_i32_ms};

    /// Records handler entry and each decoded Raft message's polling thread.
    #[derive(Clone)]
    struct ThreadRecorder {
        tx: mpsc::Sender<(&'static str, String)>,
    }

    impl ThreadRecorder {
        fn record(&self, stage: &'static str) {
            let name = thread::current().name().unwrap_or_default().to_owned();
            self.tx.send((stage, name)).unwrap();
        }
    }

    impl Tikv for ThreadRecorder {
        fn kv_get(&mut self, ctx: RpcContext<'_>, _: GetRequest, sink: UnarySink<GetResponse>) {
            self.record("KvGet");
            ctx.spawn(async move {
                let _ = sink.success(GetResponse::default()).await;
            });
        }

        fn raft(
            &mut self,
            ctx: RpcContext<'_>,
            stream: RequestStream<RaftMessage>,
            sink: ClientStreamingSink<Done>,
        ) {
            self.record("Raft");
            let recorder = self.clone();
            ctx.spawn(async move {
                stream
                    .try_for_each(|_| {
                        recorder.record("RaftReceive");
                        future::ok(())
                    })
                    .await
                    .unwrap();
                let _ = sink.success(Done::default()).await;
            });
        }

        fn batch_raft(
            &mut self,
            ctx: RpcContext<'_>,
            stream: RequestStream<BatchRaftMessage>,
            sink: ClientStreamingSink<Done>,
        ) {
            self.record("BatchRaft");
            let recorder = self.clone();
            ctx.spawn(async move {
                stream
                    .try_for_each(|_| {
                        recorder.record("BatchRaftReceive");
                        future::ok(())
                    })
                    .await
                    .unwrap();
                let _ = sink.success(Done::default()).await;
            });
        }
    }

    fn check_raft_method_threads(raft_cq_count: usize) {
        let env = Arc::new(
            EnvBuilder::new()
                .cq_count(1)
                .name_prefix(GRPC_SERVER_THREAD)
                .build(),
        );
        let (tx, rx) = mpsc::channel();
        let mut builder =
            ServerBuilder::new(env).register_service(create_tikv(ThreadRecorder { tx }));
        if raft_cq_count > 0 {
            let raft_env = Arc::new(
                EnvBuilder::new()
                    .cq_count(raft_cq_count)
                    .non_listening(true)
                    .name_prefix(GRPC_RAFT_THREAD)
                    .build(),
            );
            builder = builder.route_methods(raft_env, RAFT_METHODS);
        }
        let mut server = builder.bind("127.0.0.1", 0).build().unwrap();
        let port = server.bind_addrs().next().unwrap().1;
        server.start();
        let client_env = Arc::new(
            EnvBuilder::new()
                .cq_count(1)
                .name_prefix("test-client")
                .build(),
        );
        let client =
            TikvClient::new(ChannelBuilder::new(client_env).connect(&format!("127.0.0.1:{port}")));
        let options = || CallOption::default().timeout(Duration::from_secs(10));

        // Reopen both streams to exercise registered-call slot replenishment.
        for _ in 0..2 {
            let mut msg = RaftMessage::default();
            msg.mut_message().set_context(vec![b'x'; 256 * 1024].into());
            let mut batch = BatchRaftMessage::default();
            batch.msgs.push(msg.clone());
            let (mut sink, receiver) = client.batch_raft_opt(options()).unwrap();
            block_on(async {
                for _ in 0..3 {
                    sink.send((batch.clone(), WriteFlags::default()))
                        .await
                        .unwrap();
                }
                sink.close().await.unwrap();
                receiver.await.unwrap();
            });
            let (mut sink, receiver) = client.raft_opt(options()).unwrap();
            block_on(async {
                for _ in 0..3 {
                    sink.send((msg.clone(), WriteFlags::default()))
                        .await
                        .unwrap();
                }
                sink.close().await.unwrap();
                receiver.await.unwrap();
            });
            client
                .kv_get_opt(&GetRequest::default(), options())
                .unwrap();
        }

        let events: Vec<_> = rx.try_iter().collect();
        assert_eq!(events.len(), 18, "{events:?}");
        let served_by: HashMap<_, _> = events.iter().cloned().collect();
        assert_eq!(served_by.len(), 5, "{served_by:?}");
        let raft_prefix = if raft_cq_count > 0 {
            GRPC_RAFT_THREAD
        } else {
            GRPC_SERVER_THREAD
        };
        for (stage, name) in &events {
            let expected = if *stage == "KvGet" {
                GRPC_SERVER_THREAD
            } else {
                raft_prefix
            };
            assert!(
                name.starts_with(expected),
                "{}: {}, expected {}",
                stage,
                name,
                expected
            );
        }
        for stage in ["Raft", "RaftReceive", "BatchRaft", "BatchRaftReceive"] {
            let queues: std::collections::HashSet<_> = events
                .iter()
                .filter(|(event, _)| *event == stage)
                .map(|(_, name)| name)
                .collect();
            assert_eq!(queues.len(), raft_cq_count.max(1), "{stage}: {events:?}");
        }
        block_on(server.shutdown()).unwrap();
    }

    #[test]
    fn test_raft_methods_use_shared_cq_by_default() {
        check_raft_method_threads(0);
    }

    #[test]
    fn test_raft_methods_use_dedicated_cq() {
        check_raft_method_threads(1);
    }

    #[test]
    fn test_raft_methods_distribute_incoming_streams_across_dedicated_cqs() {
        check_raft_method_threads(2);
    }

    #[test]
    fn test_grpc_connection_idle_closes() {
        let env = Arc::new(EnvBuilder::new().cq_count(1).build());
        let health_controller = HealthController::new();
        health_controller.set_is_serving(true);

        let mut channel_builder = ChannelBuilder::new(env.clone());
        if let Some(ms) = duration_to_i32_ms(Duration::from_secs(1)) {
            channel_builder = channel_builder
                .raw_cfg_int(CString::new("grpc.max_connection_idle_ms").unwrap(), ms);
        }
        let channel_args = channel_builder.build_args();

        let mut server = ServerBuilder::new(env.clone())
            .channel_args(channel_args)
            .register_service(create_health(health_controller.get_grpc_health_service()))
            .bind("127.0.0.1", 0)
            .build()
            .unwrap();
        let addr = server
            .bind_addrs()
            .next()
            .map(|(host, port)| format!("{}:{}", host, port))
            .unwrap();
        server.start();

        let channel = ChannelBuilder::new(env).connect(&addr);
        let client = HealthClient::new(channel.clone());
        client.check(&HealthCheckRequest::default()).unwrap();

        assert!(block_on(channel.wait_for_connected(Duration::from_secs(3))));
        assert_eq!(
            channel.check_connectivity_state(false),
            ConnectivityState::GRPC_CHANNEL_READY
        );

        let changed = block_on(channel.wait_for_state_change(
            ConnectivityState::GRPC_CHANNEL_READY,
            Duration::from_secs(10),
        ));
        assert!(changed, "connection should change state after idle timeout");
        server.shutdown();
    }
}

#[cfg(any(test, feature = "testexport"))]
pub mod test_router {
    use std::sync::mpsc::*;

    use kvproto::raft_serverpb::RaftMessage;
    use rfstore::store::*;

    use super::*;

    #[derive(Clone)]
    pub struct TestRaftStoreRouter {
        tx: Sender<usize>,
        significant_msg_sender: Sender<SignificantMsg>,
    }

    impl TestRaftStoreRouter {
        pub fn new(
            tx: Sender<usize>,
            significant_msg_sender: Sender<SignificantMsg>,
        ) -> TestRaftStoreRouter {
            TestRaftStoreRouter {
                tx,
                significant_msg_sender,
            }
        }
    }

    impl StoreRouter for TestRaftStoreRouter {
        fn send(&self, _: StoreMsg) {
            let _ = self.tx.send(1);
        }
    }

    impl ProposalRouter for TestRaftStoreRouter {
        fn send(&self, _: RaftCommand) {
            let _ = self.tx.send(1);
        }
    }

    impl CasualRouter for TestRaftStoreRouter {
        fn send(&self, _: u64, _: CasualMessage) {
            let _ = self.tx.send(1);
        }
    }

    impl RaftStoreRouter for TestRaftStoreRouter {
        fn send_raft_msg(&self, _: RaftMessage) {
            let _ = self.tx.send(1);
        }

        fn significant_send(&self, _: u64, msg: SignificantMsg) {
            let _ = self.significant_msg_sender.send(msg);
        }
    }
}
