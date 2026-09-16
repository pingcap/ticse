// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Shared real-RPC fixtures for ordinary and failpoint restore retry tests.

use std::{
    convert::Infallible,
    net::TcpListener,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use futures::executor::block_on;
use grpcio::{CallOption, ClientUnaryReceiver};
use hyper::{
    Body, Response, Server,
    service::{make_service_fn, service_fn},
};
use kvproto::{
    import_sstpb::{ImportSstClient, IngestResponse, RestoreRegionRequest, RestoreRegionSource},
    kvrpcpb::{ApiVersion, Context},
};
use pd_client::PdClient;
use test_cloud_server::{ServerCluster, ServerClusterBuilder, alloc_node_id_vec, must_wait};
use tikv::config::TikvConfig;
use tokio::{
    runtime::Runtime,
    sync::{mpsc, oneshot},
};
// Five jittered backoffs can take 34 seconds before RPC/cluster overhead.
pub const WAIT_TIMEOUT: Duration = Duration::from_secs(60);

pub struct ControlledWorker {
    _runtime: Runtime,
    pub address: String,
    requests: mpsc::UnboundedReceiver<oneshot::Sender<Response<Body>>>,
    request_count: Arc<AtomicUsize>,
}

impl ControlledWorker {
    pub fn new() -> Self {
        let runtime = Runtime::new().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let address = format!("http://{}/compact", listener.local_addr().unwrap());
        let (requests_tx, requests) = mpsc::unbounded_channel();
        let request_count = Arc::new(AtomicUsize::new(0));
        let count = request_count.clone();
        let service = make_service_fn(move |_| {
            let requests_tx = requests_tx.clone();
            let count = count.clone();
            async move {
                Ok::<_, Infallible>(service_fn(move |request| {
                    let requests_tx = requests_tx.clone();
                    let count = count.clone();
                    async move {
                        assert_eq!(request.method(), hyper::Method::POST);
                        assert_eq!(request.uri().path(), "/classic-restore/v1/prepare");
                        hyper::body::to_bytes(request.into_body()).await.unwrap();
                        count.fetch_add(1, Ordering::SeqCst);
                        let (reply_tx, reply_rx) = oneshot::channel();
                        requests_tx.send(reply_tx).unwrap();
                        let mut response: Response<Body> =
                            tokio::time::timeout(WAIT_TIMEOUT, reply_rx)
                                .await
                                .expect("test did not release the Worker request")
                                .expect("test dropped the Worker response sender");
                        response
                            .headers_mut()
                            .entry(hyper::header::CONTENT_TYPE)
                            .or_insert(hyper::header::HeaderValue::from_static("application/json"));
                        Ok::<_, Infallible>(response)
                    }
                }))
            }
        });
        {
            let _guard = runtime.enter();
            let server = Server::from_tcp(listener).unwrap().serve(service);
            runtime.spawn(async move { server.await.unwrap() });
        }
        Self {
            _runtime: runtime,
            address,
            requests,
            request_count,
        }
    }

    pub fn next_request(
        &mut self,
        rpc: &mut ClientUnaryReceiver<IngestResponse>,
    ) -> oneshot::Sender<Response<Body>> {
        let requests = &mut self.requests;
        self._runtime.block_on(async {
            tokio::select! {
                result = rpc => panic!("RestoreRegion finished before calling Worker: {:?}", result),
                request = requests.recv() => request.expect("controlled Worker stopped"),
                _ = tokio::time::sleep(WAIT_TIMEOUT) => panic!("TiKV did not send the expected Worker request"),
            }
        })
    }

    pub fn assert_request_count(&mut self, expected: usize) {
        assert_eq!(self.request_count.load(Ordering::SeqCst), expected);
        assert!(matches!(
            self.requests.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
    }
}

pub const KEYSPACE_ID: u32 = 42;
pub const COMMIT_TS: u64 = 20;

pub fn raw_key(inner: &[u8]) -> Vec<u8> {
    let mut key = api_version::ApiV2::get_txn_keyspace_prefix(KEYSPACE_ID).to_vec();
    key.extend_from_slice(inner);
    key
}

/// Creates an isolated keyspace whose SST descriptors use inner keys.
pub fn cluster_with_worker(replica_count: usize) -> (ServerCluster, Vec<u16>, ControlledWorker) {
    let nodes = alloc_node_id_vec(replica_count);
    let cluster = ServerClusterBuilder::new(nodes.clone(), |_, config: &mut TikvConfig| {
        config.server.classic_restore_concurrency = 8;
    })
    .build();
    cluster.wait_region_replicated(&[], replica_count);
    cluster.new_client().split_keyspace(KEYSPACE_ID);
    cluster.wait_region_replicated(&raw_key(b"a"), replica_count);
    let worker = ControlledWorker::new();
    for node in &nodes {
        cluster
            .get_kvengine(*node)
            .comp_client
            .add_remote_compactor(worker.address.clone());
    }
    (cluster, nodes, worker)
}

pub fn restore_request(
    cluster: &ServerCluster,
    inner_key: &[u8],
    task_id: u8,
) -> (ImportSstClient, RestoreRegionRequest) {
    let mut client = cluster.new_client();
    let key = raw_key(inner_key);
    let region_id = client.get_region_id(&key);
    // ClusterClient initially assumes peers[0] is the leader when routing by
    // key. Read PD's actual leader explicitly, including after transfer.
    let (region, leader) = block_on(cluster.get_pd_client().get_region_leader_by_id(region_id))
        .unwrap()
        .unwrap();
    let mut context = Context::default();
    context.set_region_id(region_id);
    context.set_region_epoch(region.get_region_epoch().clone());
    context.set_peer(leader);
    context.set_api_version(ApiVersion::V2);
    let engine = cluster.get_kvengine(
        cluster
            .get_server_node_id(context.get_peer().get_store_id())
            .unwrap(),
    );
    must_wait(
        || {
            engine
                .get_shard_stat_opt(region_id)
                .is_some_and(|stat| stat.flushed)
        },
        30,
        || format!("Region {region_id} has not flushed"),
    );
    let channel = client.get_client_channel(context.get_peer().get_store_id());
    let mut request = RestoreRegionRequest::default();
    request.set_context(context);
    request.set_restore_task_id(vec![task_id; 32]);
    request
        .mut_storage_backend()
        .mut_s3()
        .set_bucket("restore-retry".to_owned());
    let mut source = RestoreRegionSource::default();
    source.set_name("write.sst".to_owned());
    source.set_cf("write".to_owned());
    source.set_length(1);
    request.mut_sources().push(source);
    (ImportSstClient::new(channel), request)
}

/// Publishes a fresh physical SST with exactly one version per inner key.
/// Calling this twice intentionally reproduces Worker's fresh-file-ID behavior.
pub fn build_output(
    cluster: &ServerCluster,
    request: &RestoreRegionRequest,
    keys: &[&[u8]],
) -> rfstore::store::classic_restore::worker_protocol::PrepareTaskResult {
    use bytes::Bytes;
    use kvengine::{
        UserMeta,
        dfs::{FileType, Options},
        table::{ChecksumType, InnerKey, NO_COMPRESSION, Value, sstable},
    };
    use rfstore::store::classic_restore::worker_protocol::{BuiltSst, PrepareTaskResult};
    let file_id = cluster.get_pd_client().alloc_id().unwrap();
    let mut builder = sstable::Builder::new(
        file_id,
        4096,
        NO_COMPRESSION,
        0,
        ChecksumType::default(),
        None,
    );
    for key in keys {
        let value = Value::encode_buf(
            0,
            &UserMeta::new(10, COMMIT_TS).to_array(),
            COMMIT_TS,
            b"restored-value",
        );
        builder
            .add(InnerKey::from_inner_buf(key), &Value::decode(&value), None)
            .unwrap();
    }
    let mut data = Vec::new();
    let built = builder.finish(0, &mut data).unwrap();
    let dfs = cluster.get_dfs().unwrap();
    dfs.get_runtime()
        .block_on(dfs.create(
            file_id,
            Bytes::from(data),
            Options::default().with_type(FileType::Sst).with_shard(
                request.get_context().get_region_id(),
                request.get_context().get_region_epoch().get_version(),
            ),
        ))
        .unwrap();
    PrepareTaskResult {
        outputs: vec![BuiltSst {
            file_id,
            smallest: keys.first().unwrap().to_vec(),
            biggest: keys.last().unwrap().to_vec(),
            meta_offset: built.meta_offset,
        }],
        max_ts: COMMIT_TS,
    }
}

pub fn start_restore(
    client: &ImportSstClient,
    request: &RestoreRegionRequest,
) -> ClientUnaryReceiver<IngestResponse> {
    client
        .restore_region_async_opt(request, CallOption::default().timeout(WAIT_TIMEOUT))
        .unwrap()
}

pub fn reply_output(
    reply: oneshot::Sender<Response<Body>>,
    result: &rfstore::store::classic_restore::worker_protocol::PrepareTaskResult,
) {
    reply
        .send(Response::new(Body::from(
            rfstore::store::classic_restore::worker_protocol::encode_prepare_task_result(result)
                .unwrap(),
        )))
        .unwrap();
}

pub fn restore_output(
    worker: &mut ControlledWorker,
    client: &ImportSstClient,
    request: &RestoreRegionRequest,
    result: &rfstore::store::classic_restore::worker_protocol::PrepareTaskResult,
) {
    let mut rpc = start_restore(client, request);
    reply_output(worker.next_request(&mut rpc), result);
    let response = block_on(rpc).unwrap();
    assert!(!response.has_error(), "{:?}", response);
}

/// Scans every MVCC version, so duplicate equal-timestamp versions cannot hide
/// behind an ordinary latest-value point read.
pub fn assert_versions(cluster: &ServerCluster, nodes: &[u16], region_id: u64, keys: &[&[u8]]) {
    // The leader callback precedes follower Apply. Wait for the same applied
    // custom-log sequence, including duplicate no-ops, before checking data.
    let leader = cluster.leader_of_region(region_id).unwrap();
    let leader_node = cluster.get_server_node_id(leader.get_store_id()).unwrap();
    let applied_sequence = cluster
        .get_kvengine(leader_node)
        .get_shard(region_id)
        .unwrap()
        .get_write_sequence();
    for node in nodes {
        let engine = cluster.get_kvengine(*node);
        must_wait(
            || {
                engine
                    .get_shard(region_id)
                    .is_some_and(|shard| shard.get_write_sequence() >= applied_sequence)
            },
            30,
            || format!("node {node} has not applied restore"),
        );
        let snap = engine.get_snap_access(region_id).unwrap();
        let mut iter = snap.new_iterator(kvengine::WRITE_CF, false, true, None, false);
        iter.rewind();
        let mut actual = Vec::new();
        while iter.valid() {
            assert_eq!(iter.val(), b"restored-value");
            actual.push((iter.key().to_vec(), iter.version()));
            iter.next();
        }
        let expected: Vec<_> = keys.iter().map(|key| (raw_key(key), COMMIT_TS)).collect();
        assert_eq!(actual, expected, "node {node}, region {region_id}");
    }
}
