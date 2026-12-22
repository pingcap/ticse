// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::BTreeMap,
    convert::Infallible,
    future::ready,
    net::TcpListener,
    sync::{Arc, Mutex},
    time::Duration,
};

use cloud_server::mock_kv_engine::TestKvEngine;
use codec::prelude::NumberEncoder;
use concurrency_manager::ConcurrencyManager;
use futures::executor::block_on;
use hyper::service::{make_service_fn, service_fn};
use kvengine::{
    KvEngineConfig, STORAGE_CLASS_KEY, ShardStats, SnapAccess, WRITE_CF,
    context::{IaCtx, PrepareType, SnapCtx, new_meta_file_cache},
    dfs::{Dfs, new_dfs_from_config},
    ia::{
        manager::IaManager,
        util::{IaCapacity, IaManagerOptionsBuilder},
    },
    table::{
        columnar::ColumnarMetaCache,
        fts::{FtsCache, FtsDeltaCache},
        sstable::{BlockCache, BlockCacheType},
    },
    txn_chunk_manager::{TxnChunkManager, TxnChunkManagerConfig, with_pool_size},
};
use kvproto::{
    coprocessor::{self as coppb, Request},
    kvrpcpb::{ApiVersion, Context, IsolationLevel},
};
use protobuf::Message;
use resource_control::{ResourceController, TotalCpuMonitor};
use resource_metering::ResourceTagFactory;
use rfstore::store::RegionSnapshot;
use rstest::rstest;
use schema::schema::{StorageClass, StorageClassSpec};
use security::{SecurityConfig, SecurityManager};
use tempfile::TempDir;
use test_cloud_server::{
    ServerCluster, ServerClusterBuilder, TikvWorkerOptions,
    client::{ClusterClient, ClusterClientOptions, TxnMutations, TxnWriteMethod},
    oss::{ObjectStorageService, prepare_dfs},
    tikv_worker_cop_url,
    util::{Mutation, request_major_compaction},
};
use test_coprocessor::{
    Column, ColumnBuilder, DagChunkSpliter, DagSelect, TYPE_LONG, TYPE_VAR_CHAR, Table,
    TableBuilder, handle_request, handle_streaming_select, next_id, offset_for_column,
};
use test_pd_client::PdWrapper;
use tidb_query_datatype::{
    codec::{Datum, datum, table},
    expr::EvalContext,
};
use tikv::{
    config::CoprReadPoolConfig,
    coprocessor::{
        Endpoint, Error as CopError, REQ_TYPE_ANALYZE, REQ_TYPE_CHECKSUM, REQ_TYPE_DAG,
        readpool_impl, remote_dispatcher::decode_remote_cop_request,
    },
    read_pool::ReadPool,
    server::{Config, config::RpcWorkerTasks},
    storage::txn::tests::{must_commit, must_prewrite_put},
};
use tikv_kv::{Engine, Snapshot, SnapshotExt};
use tikv_util::{
    config::{ReadableDuration, ReadableSize, VersionTrack},
    deadline::Deadline,
    info,
    memory::MemoryLimiter,
    yatp_pool::{DefaultTicker, YatpPoolBuilder},
};
use tipb::{
    Chunk, ColumnInfo, DagRequest, ExecType, Executor, Expr, ExprType, ScalarFuncSig,
    SelectResponse,
};
use tracker::{GLOBAL_TRACKERS, RequestInfo, RequestType, TrackedFuture, set_tls_tracker_token};

use crate::{
    alloc_node_id, alloc_node_id_vec, kvengine_online_config::update_config,
    rpc_worker::heavy_codec_samples, wait_for_keyspace_stats,
};

const FLAG_IGNORE_TRUNCATE: u64 = 1;
const FLAG_TRUNCATE_AS_WARNING: u64 = 1 << 1;
const MAX_INSERT_BATCH_SIZE: i64 = 200;
const MAJOR_COMPACTION_DEFAULT_TIMEOUT: Duration = Duration::from_secs(60);

fn remote_cache_test_endpoint() -> (Endpoint<TestKvEngine>, Arc<TotalCpuMonitor>, Request) {
    let mut engine = TestKvEngine::new().unwrap();
    let row_key = table::encode_row_key(1, 0);
    let row_value =
        table::encode_row(&mut EvalContext::default(), vec![Datum::I64(1)], &[1]).unwrap();
    must_prewrite_put(&mut engine, &row_key, &row_value, &row_key, 1);
    must_commit(&mut engine, &row_key, 1, 2);

    let snapshot = block_on(engine.async_snapshot(Default::default())).unwrap();
    let snap_access = snapshot.get_kvengine_snap().unwrap();
    let keyspace_id = snap_access.get_keyspace_id();
    let mut start = api_version::ApiV2::get_txn_keyspace_prefix(keyspace_id);
    let mut end = start.clone();
    start.extend(row_key);
    end.extend(table::encode_row_key(1, 1));
    let mut range = coppb::KeyRange::default();
    range.set_start(start);
    range.set_end(end);

    let mut scan = Executor::default();
    scan.set_tp(ExecType::TypeTableScan);
    scan.mut_tbl_scan().set_table_id(1);
    let mut column = ColumnInfo::default();
    column.set_column_id(1);
    column.set_tp(TYPE_LONG);
    scan.mut_tbl_scan().mut_columns().push(column);
    let mut dag = DagRequest::default();
    dag.mut_executors().push(scan);
    dag.mut_output_offsets().push(0);

    let mut request = Request::default();
    request.set_tp(REQ_TYPE_DAG);
    request.set_start_ts(u64::MAX);
    request.set_is_cache_enabled(true);
    request.set_cache_if_match_version(snapshot.ext().get_data_version().unwrap());
    request
        .mut_context()
        .set_isolation_level(IsolationLevel::Si);
    request.mut_context().set_api_version(ApiVersion::V2);
    request.mut_context().set_keyspace_id(keyspace_id);
    request.mut_context().set_region_id(snap_access.get_id());
    request.mut_ranges().push(range);
    request.set_data(dag.write_to_bytes().unwrap());

    let read_pool = ReadPool::from(readpool_impl::build_read_pool_for_test(
        &CoprReadPoolConfig::default_for_test(),
        engine,
    ));
    let mut endpoint = Endpoint::new(
        &Config::default(),
        read_pool.handle(),
        ConcurrencyManager::new(1.into()),
        None,
        ResourceTagFactory::new_for_test(),
        Arc::new(SecurityManager::default()),
    );
    let controller = ResourceController::new(resource_control::Config::default());
    let monitor = controller.total_cpu_monitor();
    endpoint.configure_remote_coprocessor(
        Arc::new(VersionTrack::new(KvEngineConfig {
            remote_coprocessor_addr: "%%%invalid-dag-remote-uri%%%".to_owned(),
            remote_coprocessor_min_blocks_size: 0,
            ..KvEngineConfig::default()
        })),
        controller,
    );
    (endpoint, monitor, request)
}

#[test]
fn test_cache_hit_skips_remote_coprocessor_dispatch() {
    let (endpoint, monitor, mut request) = remote_cache_test_endpoint();
    let data_version = request.get_cache_if_match_version();

    monitor.set_ratio(0.8);
    let hit = handle_request(&endpoint, request.clone());
    assert!(hit.get_other_error().is_empty(), "{:?}", hit);
    assert!(hit.get_is_cache_hit(), "{:?}", hit);
    assert_eq!(hit.get_cache_last_version(), data_version);
    assert!(hit.get_data().is_empty());

    request.set_cache_if_match_version(data_version.saturating_add(1));
    monitor.set_ratio(0.2);
    let local = handle_request(&endpoint, request.clone());
    assert!(local.get_other_error().is_empty(), "{:?}", local);
    assert!(!local.has_region_error(), "{:?}", local);
    assert!(!local.get_is_cache_hit(), "{:?}", local);
    let mut select = SelectResponse::default();
    select.merge_from_bytes(local.get_data()).unwrap();
    assert!(!select.has_error(), "{:?}", select);
    let rows: Vec<_> = DagChunkSpliter::new(select.take_chunks().into(), 1).collect();
    assert_eq!(rows, vec![vec![Datum::I64(1)]]);

    monitor.set_ratio(0.8);
    let remote = handle_request(&endpoint, request);
    assert!(!remote.get_is_cache_hit(), "{:?}", remote);
    assert!(
        remote.get_other_error().contains("invalid"),
        "busy TiKV should reach the configured remote worker URL, got {:?}",
        remote,
    );
}

#[test]
fn test_stream_cache_match_does_not_use_coprocessor_cache_hit() {
    let (endpoint, monitor, request) = remote_cache_test_endpoint();
    monitor.set_ratio(0.8);
    let responses = handle_streaming_select(&endpoint, request, |response| {
        assert!(!response.get_is_cache_hit(), "{:?}", response);
        assert!(!response.has_region_error(), "{:?}", response);
        assert!(response.get_other_error().is_empty(), "{:?}", response);
    });
    assert_eq!(responses.len(), 1);
    let response = &responses[0];
    assert!(!response.has_error(), "{:?}", response);
    let mut chunk = Chunk::default();
    chunk.merge_from_bytes(response.get_data()).unwrap();
    let rows: Vec<_> = DagChunkSpliter::new(vec![chunk], 1).collect();
    assert_eq!(rows, vec![vec![Datum::I64(1)]]);
}

// sort_by sorts the `$v`(a vector of `Vec<Datum>`) by the $index elements in
// `Vec<Datum>`
macro_rules! sort_by {
    ($v:ident, $index:expr, $t:ident) => {
        $v.sort_by(|a, b| match (&a[$index], &b[$index]) {
            (Datum::Null, Datum::Null) => std::cmp::Ordering::Equal,
            (Datum::$t(a), Datum::$t(b)) => a.cmp(&b),
            (Datum::Null, _) => std::cmp::Ordering::Less,
            (_, Datum::Null) => std::cmp::Ordering::Greater,
            _ => unreachable!(),
        });
    };
}

// FIXME: The break points don't work and so the test fails.
pub struct ProductTable(test_coprocessor::Table);

impl ProductTable {
    pub fn new() -> ProductTable {
        let id = ColumnBuilder::new()
            .col_type(TYPE_LONG)
            .primary_key(true)
            .build();
        let idx_id = next_id();
        let name = ColumnBuilder::new()
            .col_type(TYPE_VAR_CHAR)
            .index_key(idx_id)
            .build();
        let count = ColumnBuilder::new()
            .col_type(TYPE_LONG)
            .index_key(idx_id)
            .build();
        let table = TableBuilder::new()
            .add_col("id", id)
            .add_col("name", name)
            .add_col("count", count)
            .build();
        info!("idx_id: {}", idx_id);
        ProductTable(table)
    }
}

impl Default for ProductTable {
    fn default() -> Self {
        Self::new()
    }
}

impl std::ops::Deref for ProductTable {
    type Target = Table;

    fn deref(&self) -> &Table {
        &self.0
    }
}

fn check_chunk_datum_count(chunks: &[Chunk], datum_limit: usize) {
    let mut iter = chunks.iter();
    let res = iter.any(|x| datum::decode(&mut x.get_rows_data()).unwrap().len() != datum_limit);
    if res {
        assert!(iter.next().is_none());
    }
}

#[test]
fn test_store_batch_dag_paging_returns_complete_top_and_child_results() {
    let product = ProductTable::new();
    let mut dag_test = DagTest::with_options(&product, TikvWorkerOptions::default(), |conf| {
        conf.server.cop_max_resp_size = ReadableSize(1);
    });
    dag_test.insert_rows(100);
    let top_range = dag_test.get_key_range(0, 49);
    let mut req = DagSelect::from(&product)
        .start_ts(dag_test.get_ts())
        .key_ranges(vec![top_range.clone()])
        .build();
    let region_id = dag_test.client.get_region_id(top_range.get_start());
    let ctx = dag_test
        .client
        .new_rpc_ctx(region_id, top_range.get_start())
        .unwrap();
    let client = dag_test.client.get_kv_client(ctx.get_peer().get_store_id());
    req.set_context(ctx.clone());

    let unary = client.coprocessor(&req).unwrap();
    assert!(
        unary.has_range(),
        "expected response-size paging: {:?}",
        unary
    );

    // The top request and its child must both finish, even with a paging budget.
    req.set_paging_size(1);
    let mut child = coppb::StoreBatchTask::new();
    child.set_task_id(42);
    child.set_region_id(ctx.get_region_id());
    child.set_peer(ctx.get_peer().clone());
    child.set_region_epoch(ctx.get_region_epoch().clone());
    child.mut_ranges().push(dag_test.get_key_range(50, 99));
    req.mut_tasks().push(child);
    let response = client.coprocessor(&req).unwrap();
    assert!(!response.has_range());
    assert_eq!(response.get_batch_responses().len(), 1);
    let child = &response.get_batch_responses()[0];
    assert_eq!(child.get_task_id(), 42);
    for data in [response.get_data(), child.get_data()] {
        let mut output = tipb::SelectResponse::default();
        output.merge_from_bytes(data).unwrap();
        assert_eq!(output.get_output_counts(), &[50]);
    }
}

#[test]
fn test_remote_continuation_cache_admission_uses_client_paging_budget() {
    let mut page = coppb::Response::default();
    page.mut_range().set_end(vec![1]);
    page.set_can_be_cached(true);
    let body = bytes::Bytes::from(page.write_to_bytes().unwrap());
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let addr = listener.local_addr().unwrap();
    runtime.spawn(async move {
        let service = hyper::service::make_service_fn(move |_| {
            let body = body.clone();
            async move {
                Ok::<_, std::convert::Infallible>(hyper::service::service_fn(
                    move |request: hyper::Request<hyper::Body>| {
                        let response = hyper::Response::new(hyper::Body::from(body.clone()));
                        async move {
                            hyper::body::to_bytes(request.into_body()).await.unwrap();
                            Ok::<_, std::convert::Infallible>(response)
                        }
                    },
                ))
            }
        });
        hyper::Server::from_tcp(listener)
            .unwrap()
            .serve(service)
            .await
            .unwrap();
    });

    let product = ProductTable::new();
    let mut dag_test = DagTest::with_options(&product, TikvWorkerOptions::default(), |conf| {
        conf.kvengine.remote_coprocessor_addr = format!("http://{addr}/coprocessor");
        conf.kvengine.remote_coprocessor_min_blocks_size = 0;
        conf.kvengine.remote_coprocessor_load_aware = false;
    });
    let mut req = DagSelect::from(&product)
        .start_ts(dag_test.get_ts())
        .key_ranges(vec![dag_test.get_key_range_all()])
        .build();
    req.set_is_cache_enabled(true);
    req.set_cache_if_match_version(u64::MAX);

    for (rows, bytes, cacheable) in [(0, 0, false), (1, 0, true), (0, 1, true)] {
        req.set_paging_size(rows);
        req.set_paging_size_bytes(bytes);
        let response = dag_test.client.simple_cop_request(req.clone());
        assert_eq!(response.get_range(), page.get_range(), "{response:?}");
        assert_eq!(response.get_can_be_cached(), cacheable);
    }
}

#[rstest]
#[case::off_without_ia(false, false)]
#[case::on_without_ia(true, false)]
#[case::off_with_ia(false, true)]
#[case::on_with_ia(true, true)]
fn test_http_worker_fairness_request_routes(#[case] fairness: bool, #[case] ia: bool) {
    let product = ProductTable::new();
    let mut options = TikvWorkerOptions {
        threads_cnt: 1,
        ..Default::default()
    };
    options.coprocessor_fairness.enabled = fairness;
    options.ia_segment_size = IA_SEGMENT_SIZE;
    if !ia {
        options.disable_ia();
    }
    let mut test = DagTest::with_options(&product, options, |_| {});
    test.insert_rows(1000);
    test.perform_major_compaction();
    let start_ts = test.get_ts();
    let ranges = vec![test.get_key_range(10, 20)];
    let region_id = test
        .fetch_snapshot(start_ts.into_inner(), ranges.clone())
        .ctx
        .region_id;
    if ia {
        // Analyze does not run DAG prefetch. Cold IA reads below therefore occur
        // during fair execution, exercising the actual DFS/IA async IO path.
        let node = test.cluster.get_nodes()[0];
        let shard = test
            .cluster
            .get_kvengine(node)
            .get_shard(region_id)
            .unwrap();
        let storage_class: StorageClassSpec = StorageClass::Ia.into();
        shard.set_property(STORAGE_CLASS_KEY, &storage_class.marshal());
    }
    let snapshot = test.fetch_snapshot(start_ts.into_inner(), ranges.clone());
    let mut columns = tipb::AnalyzeColumnsReq::default();
    columns.set_columns_info(product.columns_info().into());
    let mut analyze = tipb::AnalyzeReq::default();
    analyze.set_tp(tipb::AnalyzeType::TypeColumn);
    analyze.set_col_req(columns);
    let dag = DagSelect::from(&product)
        .key_ranges(ranges.clone())
        .start_ts(start_ts)
        .build();
    for (tp, data) in [
        (REQ_TYPE_ANALYZE, analyze.write_to_bytes().unwrap()),
        (
            REQ_TYPE_CHECKSUM,
            tipb::ChecksumRequest::default().write_to_bytes().unwrap(),
        ),
        (REQ_TYPE_DAG, dag.get_data().to_vec()),
    ] {
        let mut req = Request::default();
        req.set_tp(tp);
        req.set_data(data);
        req.set_start_ts(start_ts.into_inner());
        req.set_ranges(ranges.clone().into());
        let (status, _, body) = test.execute_http(&snapshot, req, true);
        assert_eq!(
            status,
            http::StatusCode::OK,
            "{}",
            String::from_utf8_lossy(&body)
        );
        let mut response = coppb::Response::default();
        response.merge_from_bytes(&body).unwrap();
        assert!(!response.has_region_error(), "{:?}", response);
        assert!(response.get_other_error().is_empty(), "{:?}", response);
        assert!(!response.get_data().is_empty());
        let details = response.get_exec_details_v2();
        assert_eq!(details.has_read_pool_task_details(), fairness);
        if ia && tp == REQ_TYPE_ANALYZE {
            assert!(
                details
                    .get_scan_detail_v2()
                    .get_ia_remote_read_segment_count()
                    > 0
            );
            assert!(
                details
                    .get_scan_detail_v2()
                    .get_ia_remote_read_segment_bytes()
                    > 0
            );
        }
        if tp == REQ_TYPE_DAG {
            let mut select = tipb::SelectResponse::default();
            select.merge_from_bytes(response.get_data()).unwrap();
            assert_eq!(
                DagChunkSpliter::new(select.take_chunks().into(), 3).count(),
                11
            );
        }
    }
    // Invalid request types retain both protobuf and plain-text error mappings.
    let mut invalid = Request::default();
    invalid.set_tp(-1);
    for accept_pb in [false, true] {
        let (status, headers, body) = test.execute_http(&snapshot, invalid.clone(), accept_pb);
        assert_eq!(status, http::StatusCode::INTERNAL_SERVER_ERROR);
        if accept_pb {
            assert_eq!(
                headers[http::header::CONTENT_TYPE],
                tikv_util::http::CONTENT_TYPE_PROTOBUF
            );
            let mut response = coppb::Response::default();
            response.merge_from_bytes(&body).unwrap();
            assert!(response.get_other_error().contains("unsupported tp"));
        } else {
            assert!(String::from_utf8_lossy(&body).contains("unsupported tp"));
        }
    }
}

#[rstest]
#[case(false)]
#[case::ia(true)]
fn test_basic(#[case] enable_ia: bool) {
    let product = ProductTable::new();
    let mut dag_test = DagTest::new(&product);
    dag_test.setup_ia(enable_ia);
    dag_test.insert_rows(1002);

    let select_key_ranges = vec![dag_test.get_key_range(10, 15)];
    let snapshot = dag_test.fetch_snapshot(dag_test.get_ts().into_inner(), select_key_ranges);

    snapshot.print_to_info(dag_test.get_txn_chunk_manager());
}

#[rstest]
#[case(false)]
#[case::ia(true)]
fn test_analyze(#[case] enable_ia: bool) {
    let product = ProductTable::new();
    let mut dag_test = DagTest::new(&product);
    dag_test.setup_ia(enable_ia);
    dag_test.insert_rows(1001);

    if enable_ia {
        dag_test.perform_major_compaction();
    }

    let mut col_req = tipb::AnalyzeColumnsReq::default();
    col_req.set_columns_info(dag_test.table.columns_info().into());

    let mut analyze_req = tipb::AnalyzeReq::default();
    analyze_req.set_tp(tipb::AnalyzeType::TypeColumn);
    analyze_req.set_col_req(col_req);

    let mut req = coppb::Request::default();
    req.set_context(Default::default());
    req.set_start_ts(dag_test.get_ts().into_inner());

    let select_key_ranges = vec![dag_test.get_key_range(10, 20)];

    req.set_ranges(select_key_ranges.clone().into());
    req.set_tp(REQ_TYPE_ANALYZE);
    req.set_data(analyze_req.write_to_bytes().unwrap());

    let snapshot = dag_test.fetch_snapshot(dag_test.get_ts().into_inner(), select_key_ranges);

    match dag_test.execute(snapshot, req) {
        Ok(_) => info!("Analyze Ok."),
        Err(e) => panic!("Analyze failed: {:?}!", e),
    }
    dag_test.check_ia();
}

struct ScriptedStatisticsWorker {
    url: String,
    requests: Arc<Mutex<Vec<i64>>>,
}

impl ScriptedStatisticsWorker {
    fn start(runtime: &tokio::runtime::Runtime, data: u8, fail_first_checksum: bool) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let addr = listener.local_addr().unwrap();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let recorded = requests.clone();
        let service = service_fn(move |req: hyper::Request<hyper::Body>| {
            let recorded = recorded.clone();
            async move {
                let body = hyper::body::to_bytes(req.into_body()).await.unwrap();
                let (request_bytes, ..) = decode_remote_cop_request(&body).unwrap();
                let mut request = Request::default();
                request.merge_from_bytes(request_bytes).unwrap();
                let tp = request.get_tp();
                let mut requests = recorded.lock().unwrap();
                let fail = fail_first_checksum
                    && tp == REQ_TYPE_CHECKSUM
                    && !requests.contains(&REQ_TYPE_CHECKSUM);
                requests.push(tp);
                let response = if fail {
                    hyper::Response::builder()
                        .status(http::StatusCode::SERVICE_UNAVAILABLE)
                        .body(hyper::Body::from("busy"))
                        .unwrap()
                } else {
                    let mut response = coppb::Response::default();
                    response.set_data(vec![data]);
                    hyper::Response::new(hyper::Body::from(response.write_to_bytes().unwrap()))
                };
                Ok::<_, Infallible>(response)
            }
        });
        let make_service = make_service_fn(move |_| ready(Ok::<_, Infallible>(service.clone())));
        let server = {
            let _guard = runtime.enter();
            hyper::Server::from_tcp(listener)
                .unwrap()
                .serve(make_service)
        };
        runtime.spawn(server);
        Self {
            url: format!("http://{addr}/coprocessor"),
            requests,
        }
    }

    fn take_requests(&self) -> Vec<i64> {
        std::mem::take(&mut *self.requests.lock().unwrap())
    }
}

#[test]
fn test_remote_statistics_keep_selected_worker() {
    use std::sync::mpsc;

    use kvproto::kvrpcpb::CommandPri;

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let dedicated = ScriptedStatisticsWorker::start(&runtime, 9, true);
    let ordinary = ScriptedStatisticsWorker::start(&runtime, 10, false);
    let config = Arc::new(VersionTrack::new(KvEngineConfig {
        remote_worker_addr: dedicated.url.clone(),
        remote_coprocessor_addr: ordinary.url.clone(),
        remote_coprocessor_min_blocks_size: usize::MAX,
        ..Default::default()
    }));

    let mut engine = TestKvEngine::new().unwrap();
    let snapshot = block_on(engine.async_snapshot(Default::default())).unwrap();
    let snap = snapshot.get_kvengine_snap().unwrap();
    let keyspace_id = snap.get_keyspace_id();
    let region_id = snap.get_id();
    let pool_config = CoprReadPoolConfig {
        normal_concurrency: 1,
        ..CoprReadPoolConfig::default_for_test()
    };
    let read_pool = ReadPool::from(readpool_impl::build_read_pool_for_test(
        &pool_config,
        engine,
    ));
    let handle = read_pool.handle();
    let mut endpoint = Endpoint::<TestKvEngine>::new(
        &Config::default(),
        handle.clone(),
        ConcurrencyManager::new(1.into()),
        None,
        ResourceTagFactory::new_for_test(),
        Arc::new(SecurityManager::default()),
    );
    endpoint.set_remote_url(config.clone());

    let mut request = Request::default();
    request.set_start_ts(u64::MAX);
    request.mut_context().set_api_version(ApiVersion::V2);
    request.mut_context().set_region_id(region_id);
    request.mut_context().set_keyspace_id(keyspace_id);
    request.mut_context().set_priority(CommandPri::Normal);

    let mut analyze = tipb::AnalyzeReq::default();
    analyze.set_tp(tipb::AnalyzeType::TypeFullSampling);
    let mut batch = request.clone();
    batch.set_tp(REQ_TYPE_ANALYZE);
    batch.set_data(analyze.write_to_bytes().unwrap());
    let mut child = coppb::StoreBatchTask::default();
    child.set_task_id(7);
    child.set_region_id(region_id);
    batch.mut_tasks().push(child);
    let mut checksum = request;
    checksum.set_tp(REQ_TYPE_CHECKSUM);
    checksum.set_data(tipb::ChecksumRequest::default().write_to_bytes().unwrap());

    for req in [batch, checksum] {
        config
            .update(|cfg| {
                cfg.remote_worker_addr.clone_from(&dedicated.url);
                Ok::<_, ()>(())
            })
            .unwrap();
        // Keep snapshot preparation behind a barrier while the online address
        // changes, then release the read-pool thread.
        let (started, waiting) = mpsc::channel();
        let (resume, blocked) = mpsc::channel();
        handle
            .spawn(
                async move {
                    started.send(()).unwrap();
                    blocked.recv_timeout(Duration::from_secs(10)).unwrap();
                },
                CommandPri::Normal,
                keyspace_id,
                0,
            )
            .unwrap();
        waiting.recv_timeout(Duration::from_secs(10)).unwrap();
        let in_flight = endpoint.parse_and_handle_unary_request(req.clone(), None);
        config
            .update(|cfg| {
                cfg.remote_worker_addr.clear();
                Ok::<_, ()>(())
            })
            .unwrap();
        resume.send(()).unwrap();

        let response = block_on(in_flight);
        assert_eq!(response.get_data(), &[9], "{:?}", &*response);
        if req.get_tp() == REQ_TYPE_ANALYZE {
            assert_eq!(response.get_batch_responses().len(), 1);
            assert_eq!(response.get_batch_responses()[0].get_task_id(), 7);
            assert_eq!(response.get_batch_responses()[0].get_data(), &[9]);
        }
        assert_eq!(dedicated.take_requests(), vec![req.get_tp(); 2]);
        assert!(ordinary.take_requests().is_empty());

        let mut next = req;
        next.take_tasks();
        let tp = next.get_tp();
        let response = block_on(endpoint.parse_and_handle_unary_request(next, None));
        assert_eq!(response.get_data(), &[10], "{:?}", &*response);
        assert_eq!(ordinary.take_requests(), vec![tp]);
        assert!(dedicated.take_requests().is_empty());
    }
}

struct RecordingCopProxy {
    url: String,
    request_types: Arc<Mutex<Vec<i64>>>,
}

impl RecordingCopProxy {
    fn start(runtime: &tokio::runtime::Runtime, worker_id: u16) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let addr = listener.local_addr().unwrap();
        let worker_uri: hyper::Uri = tikv_worker_cop_url(worker_id).parse().unwrap();
        let request_types = Arc::new(Mutex::new(Vec::new()));

        let recorded = request_types.clone();
        let client = hyper::Client::new();
        let proxy = service_fn(move |req: hyper::Request<hyper::Body>| {
            let recorded = recorded.clone();
            let client = client.clone();
            let worker_uri = worker_uri.clone();
            async move {
                let (mut parts, body) = req.into_parts();
                let body = hyper::body::to_bytes(body).await?;
                let (request_bytes, ..) = decode_remote_cop_request(&body).unwrap();
                let mut cop_request = Request::default();
                cop_request.merge_from_bytes(request_bytes).unwrap();
                recorded.lock().unwrap().push(cop_request.get_tp());

                parts.uri = worker_uri;
                parts.headers.remove(http::header::HOST);
                client
                    .request(hyper::Request::from_parts(parts, hyper::Body::from(body)))
                    .await
            }
        });
        let make_proxy = make_service_fn(move |_| ready(Ok::<_, Infallible>(proxy.clone())));
        let server = {
            let _guard = runtime.enter();
            hyper::Server::from_tcp(listener).unwrap().serve(make_proxy)
        };
        runtime.spawn(server);

        Self {
            url: format!("http://{addr}/coprocessor"),
            request_types,
        }
    }

    fn take_request_types(&self) -> Vec<i64> {
        std::mem::take(&mut *self.request_types.lock().unwrap())
    }
}

#[test]
fn test_remote_analyze_checksum_worker_routing() {
    let worker_ids = alloc_node_id_vec(2);
    let proxy_runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let dedicated_worker = RecordingCopProxy::start(&proxy_runtime, worker_ids[0]);
    let ordinary_worker = RecordingCopProxy::start(&proxy_runtime, worker_ids[1]);
    let node = alloc_node_id();
    let mut cluster = ServerClusterBuilder::new(vec![node], |_, conf| {
        conf.kvengine.remote_worker_addr = dedicated_worker.url.clone();
        conf.kvengine.remote_coprocessor_addr = ordinary_worker.url.clone();
        // These requests must offload even with the scan-size threshold out of reach.
        conf.kvengine.remote_coprocessor_min_blocks_size = ReadableSize::gb(1).0 as usize;
        conf.kvengine.remote_coprocessor_load_aware = false;
    })
    .pd_server_cnt(1)
    .build_ext();
    cluster.start_tikv_workers(
        worker_ids,
        TikvWorkerOptions {
            // The harness uses this size to budget memory for the last worker.
            kv_target_file_size: ReadableSize::mb(1),
            ..Default::default()
        },
    );
    let mut client = cluster.new_client();
    client.split_keyspace(KEYSPACE_ID);

    let table = ProductTable::new();
    let mut row_cache = RowCache::new(&table);
    row_cache.add_rows(&[(1, Some("a"), 1), (2, Some("b"), 2), (3, Some("c"), 3)]);
    Insert::new(&mut client, false).execute(row_cache);

    let mut col_req = tipb::AnalyzeColumnsReq::default();
    col_req.set_columns_info(table.columns_info().into());
    let mut analyze = tipb::AnalyzeReq::default();
    analyze.set_tp(tipb::AnalyzeType::TypeFullSampling);
    analyze.set_col_req(col_req);
    let mut range = table.get_record_range_all();
    encode_key_range(&mut range);
    // Remote Analyze on this release reads the persisted files.
    let region_id = client.get_region_id(range.get_start());
    cluster.flush_memtable(region_id).unwrap();
    assert!(cluster.wait_for_memtable_flushed(region_id, Duration::from_secs(30)));

    let mut req = Request::default();
    req.set_tp(REQ_TYPE_ANALYZE);
    // TiDB analyzes at the maximum timestamp unless
    // `tidb_enable_analyze_snapshot` is on.
    req.set_start_ts(u64::MAX);
    req.set_ranges(vec![range.clone()].into());
    req.set_data(analyze.write_to_bytes().unwrap());
    let mut checksum = Request::default();
    checksum.set_tp(REQ_TYPE_CHECKSUM);
    checksum.set_start_ts(client.get_ts().into_inner());
    checksum.set_ranges(vec![range].into());
    checksum.set_data(tipb::ChecksumRequest::default().write_to_bytes().unwrap());

    // Check worker receipt and row counts across the online route changes.
    let status_addr = cluster.status_addr(node);
    let expected_requests = [REQ_TYPE_ANALYZE, REQ_TYPE_CHECKSUM];
    for (route_to_clear, dedicated_requests, ordinary_requests) in [
        (None, &expected_requests[..], &[][..]),
        (
            Some("kvengine.remote-worker-addr"),
            &[],
            &expected_requests[..],
        ),
        (Some("kvengine.remote-coprocessor-addr"), &[], &[]),
    ] {
        if let Some(route) = route_to_clear {
            update_config(status_addr.clone(), route, "");
        }
        let resp = client.simple_cop_request(req.clone());
        assert!(!resp.has_region_error(), "{:?}", resp);
        assert!(resp.get_other_error().is_empty(), "{:?}", resp);
        let mut analyze_resp = tipb::AnalyzeColumnsResp::default();
        analyze_resp.merge_from_bytes(resp.get_data()).unwrap();
        assert_eq!(analyze_resp.get_row_collector().get_count(), 3);

        let resp = client.simple_cop_request(checksum.clone());
        assert!(!resp.has_region_error(), "{:?}", resp);
        assert!(resp.get_other_error().is_empty(), "{:?}", resp);
        let mut checksum_resp = tipb::ChecksumResponse::default();
        checksum_resp.merge_from_bytes(resp.get_data()).unwrap();
        assert_eq!(checksum_resp.get_total_kvs(), 3);

        assert_eq!(
            dedicated_worker.take_request_types(),
            dedicated_requests,
            "dedicated worker after clearing {route_to_clear:?}"
        );
        assert_eq!(
            ordinary_worker.take_request_types(),
            ordinary_requests,
            "ordinary worker after clearing {route_to_clear:?}"
        );
    }
    drop(proxy_runtime);
}

#[test]
fn test_remote_coprocessor_offloads_heavy_response_decode() {
    let worker_ids = alloc_node_id_vec(1);
    let worker_url = tikv_worker_cop_url(worker_ids[0]);
    let mut cluster = ServerClusterBuilder::new(vec![alloc_node_id()], |_, conf| {
        conf.kvengine.remote_coprocessor_addr = worker_url.clone();
        conf.kvengine.remote_coprocessor_min_blocks_size = 0;
        conf.kvengine.remote_coprocessor_load_aware = false;
        conf.readpool.unified.keyspace_fairness.enabled = true;
        conf.readpool.unified.enable_yatp_keyspace_metrics = true;
        conf.server.rpc_worker.tasks = RpcWorkerTasks::HEAVY_CODEC;
        conf.server.rpc_worker.heavy_codec_threshold = ReadableSize::kb(1);
        conf.server.rpc_worker.heavy_codec_max_concurrency = Some(1);
    })
    .pd_server_cnt(1)
    .build_ext();
    cluster.start_tikv_workers(worker_ids, TikvWorkerOptions::default());
    let mut client = cluster.new_client();
    client.split_keyspace(KEYSPACE_ID);

    // The unflushed row makes the result large.
    let table = ProductTable::new();
    let name = "v".repeat(4096);
    let mut rows = RowCache::new(&table);
    rows.add_rows(&[(1, Some(name.as_str()), 1)]);
    Insert::new(&mut client, false).execute(rows);

    let mut range = table.get_record_range_all();
    encode_key_range(&mut range);
    let req = DagSelect::from(&table)
        .output_offsets(Some(vec![1]))
        .key_ranges(vec![range])
        .start_ts(client.get_ts())
        .build();
    let before = heavy_codec_samples(["client_decode"]);
    let resp = client.simple_cop_request(req);
    assert!(
        !resp.has_region_error() && resp.get_other_error().is_empty(),
        "{:?}",
        resp
    );
    let mut result = tipb::SelectResponse::default();
    result.merge_from_bytes(resp.get_data()).unwrap();
    assert_eq!(
        datum::decode(&mut result.get_chunks()[0].get_rows_data()).unwrap(),
        vec![Datum::Bytes(name.into_bytes())]
    );
    assert_eq!(
        heavy_codec_samples(["client_decode"]),
        before.map(|count| count + 1)
    );
}

#[rstest]
#[case(false)]
#[case::ia(true)]
fn test_checksum(#[case] enable_ia: bool) {
    let product = ProductTable::new();
    let mut dag_test = DagTest::new(&product);
    dag_test.setup_ia(enable_ia);
    dag_test.insert_rows(1000);

    if enable_ia {
        dag_test.perform_major_compaction();
    }

    let checksum = tipb::ChecksumRequest::default();
    let mut req = coppb::Request::default();
    req.set_context(Default::default());
    req.set_start_ts(dag_test.get_ts().into_inner());

    let select_key_ranges = vec![dag_test.get_key_range(10, 20)];

    req.set_ranges(select_key_ranges.clone().into());
    req.set_tp(REQ_TYPE_CHECKSUM);
    req.set_data(checksum.write_to_bytes().unwrap());

    let snapshot = dag_test.fetch_snapshot(dag_test.get_ts().into_inner(), select_key_ranges);

    match dag_test.execute(snapshot, req) {
        Ok(_) => info!("Checksum Ok."),
        Err(e) => panic!("Checksum failed: {:?}!", e),
    }
    dag_test.check_ia();
}

#[rstest]
#[case(false)]
#[case(true)]
fn test_ia_prefetch_on_yatp(#[case] prepare_on_caller: bool) {
    let product = ProductTable::new();
    let mut dag_test = DagTest::new(&product);
    dag_test.setup_ia(true);
    dag_test.snap_ctx.prepare_on_caller = prepare_on_caller;
    dag_test.insert_rows(1000);
    dag_test.perform_major_compaction();

    let range = dag_test.get_key_range(10, 20);
    let snap_access = dag_test.get_snap_access(dag_test.get_ts().into_inner(), vec![range.clone()]);
    let mut builder = YatpPoolBuilder::new(DefaultTicker);
    let pool = builder
        .name_prefix("ia-prefetch-yatp")
        .max_tasks(16)
        .build_future_pool();

    let snap_ctx = dag_test.snap_ctx.clone();
    let first_snap_access = snap_access.clone();
    let first_range = range.clone();
    let first = pool
        .spawn_handle(async move {
            tokio::runtime::Handle::try_current().unwrap_err();
            tikv::coprocessor::prefetch_ia_remote_segments(
                "prefetch-on-yatp",
                &snap_ctx,
                &first_snap_access,
                &[first_range],
                Deadline::from_now(Duration::from_secs(10)),
            )
            .await
        })
        .unwrap();
    let first_cache_hit = tikv_util::future::block_on_timeout(first, Duration::from_secs(15))
        .expect("first IA prefetch on Yatp timed out")
        .unwrap()
        .unwrap()
        .0
        .unwrap();
    assert!(first_cache_hit < 1.0);

    let snap_ctx = dag_test.snap_ctx.clone();
    let second = pool
        .spawn_handle(async move {
            tokio::runtime::Handle::try_current().unwrap_err();
            tikv::coprocessor::prefetch_ia_remote_segments(
                "prefetch-on-yatp",
                &snap_ctx,
                &snap_access,
                &[range],
                Deadline::from_now(Duration::from_secs(10)),
            )
            .await
        })
        .unwrap();
    let second_cache_hit = tikv_util::future::block_on_timeout(second, Duration::from_secs(15))
        .expect("second IA prefetch on Yatp timed out")
        .unwrap()
        .unwrap()
        .0
        .unwrap();
    assert_eq!(second_cache_hit, 1.0);

    pool.shutdown();
}

#[rstest]
#[case(false)]
#[case::ia(true)]
fn test_stack_guard(#[case] enable_ia: bool) {
    let rows = vec![
        (1, Some("v:0"), 1),
        (2, Some("v:4"), 1),
        (3, Some("v:5"), 1),
        (4, Some("v:3"), 1),
        (5, Some("v:1"), 1),
    ];

    let product = ProductTable::new();
    let mut dag_test = DagTest::new(&product);
    dag_test.setup_ia(enable_ia);
    dag_test.insert_and_commit(&rows);

    let req = {
        let mut expr = Expr::default();
        for _ in 0..101 {
            let mut e = Expr::default();
            e.mut_children().push(expr);
            expr = e;
        }
        let mut e = Executor::default();
        e.mut_selection().mut_conditions().push(expr);
        let mut dag = tipb::DagRequest::default();
        dag.mut_executors().push(e);
        let mut req = coppb::Request::default();
        req.set_tp(REQ_TYPE_DAG);
        req.set_data(dag.write_to_bytes().unwrap());
        req
    };

    let select_key_range = dag_test.get_key_range_all();
    let snapshot = dag_test.fetch_snapshot(dag_test.get_ts().into_inner(), vec![select_key_range]);
    match dag_test.execute(snapshot, req) {
        Ok(_) => panic!("Should fail"),
        Err(e) => info!("E: {}", e),
    }
}

#[rstest]
#[case(false, false)]
#[case::ia(false, true)]
#[case::txn_file(true, false)]
#[case::txn_file_ia(true, true)]
fn test_select_all_scan(#[case] use_txn_file: bool, #[case] enable_ia: bool) {
    let make_row = |i| -> (i64, Option<String>, i64) {
        let id = i;
        let name = format!("v:{i}");
        let count = 1;
        (id, Some(name), count)
    };

    let write_rows = |dag_test: &mut DagTest<'_>, i, j, use_txn_file| {
        let rows: Vec<_> = (i..j).map(make_row).collect();
        let rows_ref: Vec<_> = rows
            .iter()
            .map(|(id, name, count)| (*id, name.as_deref(), *count))
            .collect();
        dag_test.insert_and_commit_opt(&rows_ref, use_txn_file);
        rows
    };

    let product = ProductTable::new();
    let mut dag_test = DagTest::new(&product);
    dag_test.setup_ia(enable_ia);
    let mut rows = write_rows(&mut dag_test, 1, 7, false);
    rows.append(&mut write_rows(&mut dag_test, 11, 17, use_txn_file));
    rows.append(&mut write_rows(&mut dag_test, 21, 27, false));
    rows.append(&mut write_rows(&mut dag_test, 100, 400, false));

    if enable_ia {
        dag_test.perform_major_compaction();
    }

    let select_key_range = dag_test.get_key_range_all();
    let snapshot = dag_test.fetch_snapshot(dag_test.get_ts().into_inner(), vec![select_key_range]);

    let req = {
        DagSelect::from(&product)
            .output_offsets(Some(vec![0, 1, 2]))
            .key_ranges(vec![dag_test.get_key_range_all()])
            .start_ts(dag_test.get_ts())
            .build()
    };

    let cop_resp = match dag_test.execute(snapshot, req) {
        Ok(resp) => resp,
        Err(e) => panic!("{}", e),
    };
    let scan_detail_v2 = cop_resp.get_exec_details_v2().get_scan_detail_v2();
    assert!(scan_detail_v2.get_processed_versions() > 0);
    assert!(scan_detail_v2.get_total_versions() >= scan_detail_v2.get_processed_versions());
    assert!(scan_detail_v2.get_processed_versions_size() > 0);
    assert!(scan_detail_v2.get_total_versions_size() > 0);
    if enable_ia {
        assert!(scan_detail_v2.get_ia_remote_read_segment_count() > 0);
        assert!(scan_detail_v2.get_ia_remote_read_segment_bytes() > 0);
        assert!(scan_detail_v2.get_ia_remote_read_segment_nanos() > 0);
        assert!(
            scan_detail_v2.get_ia_remote_read_segment_count()
                + scan_detail_v2.get_ia_cache_hit_count()
                > 0
        );
    } else {
        assert_eq!(scan_detail_v2.get_ia_remote_read_segment_count(), 0);
        assert_eq!(scan_detail_v2.get_ia_remote_read_segment_bytes(), 0);
        assert_eq!(scan_detail_v2.get_ia_remote_read_segment_nanos(), 0);
        assert_eq!(scan_detail_v2.get_ia_cache_hit_count(), 0);
    }

    let mut resp = tipb::SelectResponse::default();
    resp.merge_from_bytes(cop_resp.get_data()).unwrap();

    let spliter = DagChunkSpliter::new(resp.take_chunks().into(), 3);
    for (row, (id, name, cnt)) in spliter.zip(rows) {
        let name_datum = name.map(|s| s.into_bytes()).into();
        let expected_encoded = datum::encode_value(
            &mut EvalContext::default(),
            &[Datum::I64(id), name_datum, cnt.into()],
        )
        .unwrap();
        let result_encoded = datum::encode_value(&mut EvalContext::default(), &row).unwrap();
        assert_eq!(result_encoded, &*expected_encoded);
    }
    dag_test.check_ia();
}

#[test]
fn test_non_ia_region_prefetch_skips_ia_remote_read_charge_when_worker_ia_enabled() {
    let product = ProductTable::new();
    let mut dag_test = DagTest::new(&product);
    dag_test.setup_ia(true);
    dag_test.insert_rows(1000);
    dag_test.perform_major_compaction();

    let key_range = dag_test.get_key_range(10, 20);
    let start_ts = dag_test.get_ts().into_inner();
    let snap_access = dag_test.get_snap_access(start_ts, vec![key_range.clone()]);
    assert!(
        !snap_access.is_sync(),
        "non-IA regions may still be prepared as async IA files when worker IA is enabled"
    );
    assert!(
        !snap_access.from_ia_region(),
        "snapshot should be from a non-IA region"
    );

    let charged_bytes_before = dag_test.ia_remote_read_total_bytes_consumed();
    let (cache_hit, _prefetched) = dag_test
        .ctx
        .rt
        .block_on(tikv::coprocessor::prefetch_ia_remote_segments(
            "test_non_ia_region",
            &dag_test.snap_ctx,
            &snap_access,
            &[key_range],
            Deadline::from_now(Duration::from_secs(60)),
        ))
        .unwrap();
    assert!(
        cache_hit.is_some_and(|hit| hit < 1.0),
        "prefetch should still fetch IA segments for non-IA regions: {:?}",
        cache_hit
    );
    dag_test.check_ia_segments();
    assert_eq!(
        dag_test.ia_remote_read_total_bytes_consumed(),
        charged_bytes_before
    );
}

#[test]
fn test_ia_region_prefetch_charges_ia_remote_read_after_snapshot_round_trip() {
    let product = ProductTable::new();
    let mut dag_test = DagTest::new(&product);
    dag_test.setup_ia(true);
    dag_test.insert_rows(1000);
    dag_test.perform_major_compaction();

    let key_range = dag_test.get_key_range(10, 20);
    let start_ts = dag_test.get_ts().into_inner();

    // Mark the source shard as IA before the remote-cop snapshot is serialized.
    let region_id = dag_test
        .fetch_snapshot(start_ts, vec![key_range.clone()])
        .ctx
        .get_region_id();
    let node_id = dag_test.cluster.get_nodes()[0];
    let shard = dag_test
        .cluster
        .get_kvengine(node_id)
        .get_shard(region_id)
        .unwrap();
    let storage_class_spec: StorageClassSpec = StorageClass::Ia.into();
    shard.set_property(STORAGE_CLASS_KEY, &storage_class_spec.marshal());

    // Reconstruct the worker snapshot and verify its prefetch charges IA reads.
    let snap_access = dag_test.get_snap_access(start_ts, vec![key_range.clone()]);
    assert!(snap_access.from_ia_region());
    let charged_bytes_before = dag_test.ia_remote_read_total_bytes_consumed();
    let (cache_hit, _prefetched) = dag_test
        .ctx
        .rt
        .block_on(tikv::coprocessor::prefetch_ia_remote_segments(
            "test_ia_region",
            &dag_test.snap_ctx,
            &snap_access,
            &[key_range],
            Deadline::from_now(Duration::from_secs(60)),
        ))
        .unwrap();
    assert!(
        cache_hit.is_some_and(|hit| hit < 1.0),
        "prefetch should fetch remote segments for IA regions: {:?}",
        cache_hit
    );
    dag_test.check_ia_segments();
    assert!(
        dag_test.ia_remote_read_total_bytes_consumed() > charged_bytes_before,
        "IA region prefetch should charge the IA remote-read limiter"
    );
}

#[rstest]
#[case(false)]
#[case::ia(true)]
fn test_batch_row_limit(#[case] enable_ia: bool) {
    let rows = vec![
        (1, Some("name:0"), 2),
        (2, Some("name:4"), 3),
        (4, Some("name:3"), 1),
        (5, Some("name:1"), 4),
    ];

    let batch_row_limit = 3;
    let chunk_datum_limit = batch_row_limit * 3; // we have 3 fields.
    let product = ProductTable::new();
    let mut dag_test = DagTest::new(&product);
    dag_test.setup_ia(enable_ia);
    dag_test.insert_and_commit(&rows);

    // let mut cfg = Config::default();
    // cfg.end_point_batch_row_limit = batch_row_limit;

    let req = DagSelect::from(&product)
        .start_ts(dag_test.get_ts())
        .build();

    let mut resp = dag_test.select_all(req, None);

    check_chunk_datum_count(resp.get_chunks(), chunk_datum_limit);

    let splitter = DagChunkSpliter::new(resp.take_chunks().into(), 3);

    for (row, (id, name, count)) in splitter.zip(rows) {
        let name_datum = name.map(|s| s.as_bytes()).into();
        let expected_encoded = datum::encode_value(
            &mut EvalContext::default(),
            &[Datum::I64(id), name_datum, count.into()],
        )
        .unwrap();
        let result_encoded = datum::encode_value(&mut EvalContext::default(), &row).unwrap();
        assert_eq!(result_encoded, &*expected_encoded);
    }
}

#[rstest]
#[case(false)]
#[case::ia(true)]
fn test_group_by(#[case] enable_ia: bool) {
    let rows = vec![
        (1, Some("name:0"), 2),
        (2, Some("name:2"), 3),
        (4, Some("name:0"), 1),
        (5, Some("name:1"), 4),
    ];

    let product = ProductTable::new();
    let mut dag_test = DagTest::new(&product);
    dag_test.setup_ia(enable_ia);
    dag_test.insert_and_commit(&rows);

    // for dag
    let req = DagSelect::from(&product)
        .group_by(&[&product["name"]])
        .output_offsets(Some(vec![0]))
        .start_ts(dag_test.get_ts())
        .build();

    let mut resp = dag_test.select_all(req, None);

    // should only have name:0, name:2 and name:1
    let mut row_count = 0;
    let spliter = DagChunkSpliter::new(resp.take_chunks().into(), 1);
    let mut results = spliter.collect::<Vec<Vec<Datum>>>();
    sort_by!(results, 0, Bytes);
    for (row, name) in results.iter().zip(&[b"name:0", b"name:1", b"name:2"]) {
        let expected_encoded =
            datum::encode_value(&mut EvalContext::default(), &[Datum::Bytes(name.to_vec())])
                .unwrap();
        let result_encoded = datum::encode_value(&mut EvalContext::default(), row).unwrap();
        assert_eq!(result_encoded, &*expected_encoded);
        row_count += 1;
    }
    assert_eq!(row_count, 3);
}

#[rstest]
#[case(false)]
#[case::ia(true)]
fn test_aggr_count(#[case] enable_ia: bool) {
    let rows = vec![
        (1, Some("name:0"), 2),
        (2, Some("name:3"), 3),
        (4, Some("name:0"), 1),
        (5, Some("name:5"), 4),
        (6, Some("name:5"), 4),
        (7, None, 4),
    ];

    let product = ProductTable::new();
    let mut dag_test = DagTest::new(&product);
    dag_test.setup_ia(enable_ia);
    dag_test.insert_and_commit(&rows);

    let exp = vec![
        (Datum::Null, 1),
        (Datum::Bytes(b"name:0".to_vec()), 2),
        (Datum::Bytes(b"name:3".to_vec()), 1),
        (Datum::Bytes(b"name:5".to_vec()), 2),
    ];

    // for dag
    let req = DagSelect::from(&product)
        .count(&product["count"])
        .group_by(&[&product["name"]])
        .output_offsets(Some(vec![0, 1]))
        .start_ts(dag_test.get_ts())
        .build();

    let mut resp = dag_test.select_all(req, None);

    let mut row_count = 0;
    let exp_len = exp.len();
    let spliter = DagChunkSpliter::new(resp.take_chunks().into(), 2);
    let mut results = spliter.collect::<Vec<Vec<Datum>>>();
    sort_by!(results, 1, Bytes);
    for (row, (name, cnt)) in results.iter().zip(exp) {
        let expected_datum = vec![Datum::U64(cnt), name];
        let expected_encoded =
            datum::encode_value(&mut EvalContext::default(), &expected_datum).unwrap();
        let result_encoded = datum::encode_value(&mut EvalContext::default(), row).unwrap();
        assert_eq!(&*result_encoded, &*expected_encoded);
        row_count += 1;
    }
    assert_eq!(row_count, exp_len);

    let exp = vec![
        (vec![Datum::Null, Datum::I64(4)], 1),
        (vec![Datum::Bytes(b"name:0".to_vec()), Datum::I64(1)], 1),
        (vec![Datum::Bytes(b"name:0".to_vec()), Datum::I64(2)], 1),
        (vec![Datum::Bytes(b"name:3".to_vec()), Datum::I64(3)], 1),
        (vec![Datum::Bytes(b"name:5".to_vec()), Datum::I64(4)], 2),
    ];

    // for dag
    let req = DagSelect::from(&product)
        .count(&product["id"])
        .group_by(&[&product["name"], &product["count"]])
        .start_ts(dag_test.get_ts())
        .build();

    let mut resp = dag_test.select_all(req, None);

    let mut row_count = 0;
    let exp_len = exp.len();
    let spliter = DagChunkSpliter::new(resp.take_chunks().into(), 3);
    let mut results = spliter.collect::<Vec<Vec<Datum>>>();
    sort_by!(results, 1, Bytes);
    for (row, (gk_data, cnt)) in results.iter().zip(exp) {
        let mut expected_datum = vec![Datum::U64(cnt)];
        expected_datum.extend_from_slice(gk_data.as_slice());
        let expected_encoded =
            datum::encode_value(&mut EvalContext::default(), &expected_datum).unwrap();
        let result_encoded = datum::encode_value(&mut EvalContext::default(), row).unwrap();
        assert_eq!(&*result_encoded, &*expected_encoded);
        row_count += 1;
    }
    assert_eq!(row_count, exp_len);
}

#[rstest]
#[case(false)]
#[case::ia(true)]
fn test_aggr_first(#[case] enable_ia: bool) {
    let rows = vec![
        (1, Some("name:0"), 2),
        (2, Some("name:3"), 3),
        (3, Some("name:5"), 3),
        (4, Some("name:0"), 1),
        (5, Some("name:5"), 4),
        (6, Some("name:5"), 4),
        (7, None, 4),
        (8, None, 5),
        (9, Some("name:5"), 5),
        (10, None, 6),
    ];

    let product = ProductTable::new();
    let mut dag_test = DagTest::new(&product);
    dag_test.setup_ia(enable_ia);
    dag_test.insert_and_commit(&rows);

    let exp = vec![
        (Datum::Null, 7),
        (Datum::Bytes(b"name:0".to_vec()), 1),
        (Datum::Bytes(b"name:3".to_vec()), 2),
        (Datum::Bytes(b"name:5".to_vec()), 3),
    ];

    // for dag
    let req = DagSelect::from(&product)
        .first(&product["id"])
        .group_by(&[&product["name"]])
        .output_offsets(Some(vec![0, 1]))
        .start_ts(dag_test.get_ts())
        .build();

    let mut resp = dag_test.select_all(req, None);

    let mut row_count = 0;
    let exp_len = exp.len();
    let spliter = DagChunkSpliter::new(resp.take_chunks().into(), 2);
    let mut results = spliter.collect::<Vec<Vec<Datum>>>();
    sort_by!(results, 1, Bytes);
    for (row, (name, id)) in results.iter().zip(exp) {
        let expected_datum = vec![Datum::I64(id), name];
        let expected_encoded =
            datum::encode_value(&mut EvalContext::default(), &expected_datum).unwrap();
        let result_encoded = datum::encode_value(&mut EvalContext::default(), row).unwrap();
        assert_eq!(&*result_encoded, &*expected_encoded);
        row_count += 1;
    }
    assert_eq!(row_count, exp_len);

    let exp = vec![
        (5, Datum::Null),
        (6, Datum::Null),
        (2, Datum::Bytes(b"name:0".to_vec())),
        (1, Datum::Bytes(b"name:0".to_vec())),
        (3, Datum::Bytes(b"name:3".to_vec())),
        (4, Datum::Bytes(b"name:5".to_vec())),
    ];

    // for dag
    let req = DagSelect::from(&product)
        .first(&product["name"])
        .group_by(&[&product["count"]])
        .output_offsets(Some(vec![0, 1]))
        .start_ts(dag_test.get_ts())
        .build();

    let mut resp = dag_test.select_all(req, None);

    let mut row_count = 0;
    let exp_len = exp.len();
    let spliter = DagChunkSpliter::new(resp.take_chunks().into(), 2);
    let mut results = spliter.collect::<Vec<Vec<Datum>>>();
    sort_by!(results, 0, Bytes);
    for (row, (count, name)) in results.iter().zip(exp) {
        let expected_datum = vec![name, Datum::I64(count)];
        let expected_encoded =
            datum::encode_value(&mut EvalContext::default(), &expected_datum).unwrap();
        let result_encoded = datum::encode_value(&mut EvalContext::default(), row).unwrap();
        assert_eq!(&*result_encoded, &*expected_encoded);
        row_count += 1;
    }
    assert_eq!(row_count, exp_len);
}

#[rstest]
#[case(false)]
#[case::ia(true)]
fn test_aggr_avg(#[case] enable_ia: bool) {
    let rows = vec![
        (1, Some("name:0"), 2),
        (2, Some("name:3"), 3),
        (4, Some("name:0"), 1),
        (5, Some("name:5"), 4),
        (6, Some("name:5"), 4),
        (7, None, 4),
    ];

    let product = ProductTable::new();
    let mut dag_test = DagTest::new(&product);
    dag_test.setup_ia(enable_ia);
    dag_test.insert_and_commit(&rows);

    let mut row_cache = dag_test.get_row_cache();

    let mut container = BTreeMap::<i64, Datum>::new();
    row_cache
        .add_col(&mut container, &product["id"], Datum::I64(8))
        .add_col(
            &mut container,
            &product["name"],
            Datum::Bytes(b"name:4".to_vec()),
        )
        .add_col(&mut container, &product["count"], Datum::Null)
        .push(container);

    Txn::auto_commit(dag_test.get_inserter(), row_cache);

    let exp = vec![
        (Datum::Null, (Datum::Dec(4.into()), 1)),
        (Datum::Bytes(b"name:0".to_vec()), (Datum::Dec(3.into()), 2)),
        (Datum::Bytes(b"name:3".to_vec()), (Datum::Dec(3.into()), 1)),
        (Datum::Bytes(b"name:4".to_vec()), (Datum::Null, 0)),
        (Datum::Bytes(b"name:5".to_vec()), (Datum::Dec(8.into()), 2)),
    ];

    // for dag
    let req = DagSelect::from(&product)
        .avg(&product["count"])
        .group_by(&[&product["name"]])
        .start_ts(dag_test.get_ts())
        .build();

    let mut resp = dag_test.select_all(req, None);

    let mut row_count = 0;
    let exp_len = exp.len();
    let spliter = DagChunkSpliter::new(resp.take_chunks().into(), 3);
    let mut results = spliter.collect::<Vec<Vec<Datum>>>();
    sort_by!(results, 2, Bytes);
    for (row, (name, (sum, cnt))) in results.iter().zip(exp) {
        let expected_datum = vec![Datum::U64(cnt), sum, name];
        let expected_encoded =
            datum::encode_value(&mut EvalContext::default(), &expected_datum).unwrap();
        let result_encoded = datum::encode_value(&mut EvalContext::default(), row).unwrap();
        assert_eq!(&*result_encoded, &*expected_encoded);
        row_count += 1;
    }
    assert_eq!(row_count, exp_len);
}

#[rstest]
#[case(false)]
#[case::ia(true)]
fn test_aggr_sum(#[case] enable_ia: bool) {
    let rows = vec![
        (1, Some("name:0"), 2),
        (2, Some("name:3"), 3),
        (4, Some("name:0"), 1),
        (5, Some("name:5"), 4),
        (6, Some("name:5"), 4),
        (7, None, 4),
    ];

    let product = ProductTable::new();
    let mut dag_test = DagTest::new(&product);
    dag_test.setup_ia(enable_ia);
    dag_test.insert_and_commit(&rows);

    let exp = vec![
        (Datum::Null, 4),
        (Datum::Bytes(b"name:0".to_vec()), 3),
        (Datum::Bytes(b"name:3".to_vec()), 3),
        (Datum::Bytes(b"name:5".to_vec()), 8),
    ];
    // for dag
    let req = DagSelect::from(&product)
        .sum(&product["count"])
        .group_by(&[&product["name"]])
        .output_offsets(Some(vec![0, 1]))
        .start_ts(dag_test.get_ts())
        .build();
    let mut resp = dag_test.select_all(req, None);
    let mut row_count = 0;
    let exp_len = exp.len();
    let spliter = DagChunkSpliter::new(resp.take_chunks().into(), 2);
    let mut results = spliter.collect::<Vec<Vec<Datum>>>();
    sort_by!(results, 1, Bytes);
    for (row, (name, cnt)) in results.iter().zip(exp) {
        let expected_datum = vec![Datum::Dec(cnt.into()), name];
        let expected_encoded =
            datum::encode_value(&mut EvalContext::default(), &expected_datum).unwrap();
        let result_encoded = datum::encode_value(&mut EvalContext::default(), row).unwrap();
        assert_eq!(&*result_encoded, &*expected_encoded);
        row_count += 1;
    }
    assert_eq!(row_count, exp_len);
}

#[rstest]
#[case(false)]
#[case::ia(true)]
fn test_aggr_extra(#[case] enable_ia: bool) {
    let rows = vec![
        (1, Some("name:0"), 2),
        (2, Some("name:3"), 3),
        (4, Some("name:0"), 1),
        (5, Some("name:5"), 4),
        (6, Some("name:5"), 5),
        (7, None, 4),
    ];

    let product = ProductTable::new();
    let mut dag_test = DagTest::new(&product);
    dag_test.setup_ia(enable_ia);
    dag_test.insert_and_commit(&rows);

    let mut txn = Txn::new();
    let mut row_cache = dag_test.get_row_cache();

    txn.begin(dag_test.get_ts());

    for &(id, name) in &[(8, b"name:5"), (9, b"name:6")] {
        let mut container = row_cache.container();

        row_cache
            .add_col(&mut container, &product["id"], Datum::I64(id))
            .add_col(
                &mut container,
                &product["name"],
                Datum::Bytes(name.to_vec()),
            )
            .add_col(&mut container, &product["count"], Datum::Null)
            .push(container);
    }

    txn.prewrite(dag_test.get_inserter(), row_cache);
    txn.commit();

    for i in 1..4 {
        let rows: Vec<_> = (i * 100..(i + 1) * 100)
            .map(|i| (i, Some("name:zzz"), i))
            .collect();
        dag_test.insert_and_commit(&rows);
    }

    if enable_ia {
        dag_test.perform_major_compaction();
    }

    let exp = vec![
        (Datum::Null, Datum::I64(4), Datum::I64(4)),
        (
            Datum::Bytes(b"name:0".to_vec()),
            Datum::I64(2),
            Datum::I64(1),
        ),
        (
            Datum::Bytes(b"name:3".to_vec()),
            Datum::I64(3),
            Datum::I64(3),
        ),
        (
            Datum::Bytes(b"name:5".to_vec()),
            Datum::I64(5),
            Datum::I64(4),
        ),
        (Datum::Bytes(b"name:6".to_vec()), Datum::Null, Datum::Null),
        (
            Datum::Bytes(b"name:zzz".to_vec()),
            Datum::I64(399),
            Datum::I64(100),
        ),
    ];

    // for dag
    let req = DagSelect::from(&product)
        .max(&product["count"])
        .min(&product["count"])
        .group_by(&[&product["name"]])
        .start_ts(dag_test.get_ts())
        .build();

    let mut resp = dag_test.select_all(req, None);

    let mut row_count = 0;
    let exp_len = exp.len();
    let spliter = DagChunkSpliter::new(resp.take_chunks().into(), 3);
    let mut results = spliter.collect::<Vec<Vec<Datum>>>();
    sort_by!(results, 2, Bytes);
    for (row, (name, max, min)) in results.iter().zip(exp) {
        let expected_datum = vec![max, min, name];
        let expected_encoded =
            datum::encode_value(&mut EvalContext::default(), &expected_datum).unwrap();
        let result_encoded = datum::encode_value(&mut EvalContext::default(), row).unwrap();
        assert_eq!(result_encoded, &*expected_encoded);
        row_count += 1;
    }
    assert_eq!(row_count, exp_len);
    dag_test.check_ia();
}

#[rstest]
#[case(false)]
#[case::ia(true)]
fn test_aggr_bit_ops(#[case] enable_ia: bool) {
    let rows = vec![
        (1, Some("name:0"), 2),
        (2, Some("name:3"), 3),
        (4, Some("name:0"), 1),
        (5, Some("name:5"), 4),
        (6, Some("name:5"), 5),
        (7, None, 4),
    ];

    let product = ProductTable::new();
    let mut dag_test = DagTest::new(&product);
    dag_test.setup_ia(enable_ia);
    dag_test.insert_and_commit(&rows);

    let mut txn = Txn::new();
    let mut row_cache = dag_test.get_row_cache();

    txn.begin(dag_test.get_ts());

    for &(id, name) in &[(8, b"name:5"), (9, b"name:6")] {
        let mut container = row_cache.container();

        row_cache
            .add_col(&mut container, &product["id"], Datum::I64(id))
            .add_col(
                &mut container,
                &product["name"],
                Datum::Bytes(name.to_vec()),
            )
            .add_col(&mut container, &product["count"], Datum::Null)
            .push(container);
    }

    txn.prewrite(dag_test.get_inserter(), row_cache);
    txn.commit();

    let exp = vec![
        (Datum::Null, Datum::I64(4), Datum::I64(4), Datum::I64(4)),
        (
            Datum::Bytes(b"name:0".to_vec()),
            Datum::I64(0),
            Datum::I64(3),
            Datum::I64(3),
        ),
        (
            Datum::Bytes(b"name:3".to_vec()),
            Datum::I64(3),
            Datum::I64(3),
            Datum::I64(3),
        ),
        (
            Datum::Bytes(b"name:5".to_vec()),
            Datum::I64(4),
            Datum::I64(5),
            Datum::I64(1),
        ),
        (
            Datum::Bytes(b"name:6".to_vec()),
            Datum::I64(-1),
            Datum::I64(0),
            Datum::I64(0),
        ),
    ];

    // for dag
    let req = DagSelect::from(&product)
        .bit_and(&product["count"])
        .bit_or(&product["count"])
        .bit_xor(&product["count"])
        .group_by(&[&product["name"]])
        .output_offsets(Some(vec![0, 1, 2, 3]))
        .start_ts(dag_test.get_ts())
        .build();
    let mut resp = dag_test.select_all(req, None);
    let mut row_count = 0;
    let exp_len = exp.len();
    let spliter = DagChunkSpliter::new(resp.take_chunks().into(), 4);
    let mut results = spliter.collect::<Vec<Vec<Datum>>>();
    sort_by!(results, 3, Bytes);
    for (row, (name, bitand, bitor, bitxor)) in results.iter().zip(exp) {
        let expected_datum = vec![bitand, bitor, bitxor, name];
        let expected_encoded =
            datum::encode_value(&mut EvalContext::default(), &expected_datum).unwrap();
        let result_encoded = datum::encode_value(&mut EvalContext::default(), row).unwrap();
        assert_eq!(result_encoded, &*expected_encoded);
        row_count += 1;
    }
    assert_eq!(row_count, exp_len);
}

#[rstest]
#[case(false)]
#[case::ia(true)]
fn test_order_by_column(#[case] enable_ia: bool) {
    let rows = vec![
        (1, Some("name:0"), 2),
        (2, Some("name:3"), 3),
        (4, Some("name:0"), 1),
        (5, Some("name:6"), 4),
        (6, Some("name:5"), 4),
        (7, Some("name:4"), 4),
        (8, None, 4),
    ];

    let product = ProductTable::new();
    let mut dag_test = DagTest::new(&product);
    dag_test.setup_ia(enable_ia);
    dag_test.insert_and_commit(&rows);

    let exp = vec![
        (8, None, 4),
        (7, Some("name:4"), 4),
        (6, Some("name:5"), 4),
        (5, Some("name:6"), 4),
        (2, Some("name:3"), 3),
    ];

    // for dag
    let req = DagSelect::from(&product)
        .order_by(&product["count"], true)
        .order_by(&product["name"], false)
        .limit(5)
        .start_ts(dag_test.get_ts())
        .build();
    let mut resp = dag_test.select_all(req, None);
    let mut row_count = 0;
    let spliter = DagChunkSpliter::new(resp.take_chunks().into(), 3);
    for (row, (id, name, cnt)) in spliter.zip(exp) {
        let name_datum = name.map(|s| s.as_bytes()).into();
        let expected_encoded = datum::encode_value(
            &mut EvalContext::default(),
            &[i64::from(id).into(), name_datum, i64::from(cnt).into()],
        )
        .unwrap();
        let result_encoded = datum::encode_value(&mut EvalContext::default(), &row).unwrap();
        assert_eq!(&*result_encoded, &*expected_encoded);
        row_count += 1;
    }
    assert_eq!(row_count, 5);
}

#[rstest]
#[case(false)]
#[case::ia(true)]
fn test_limit(#[case] enable_ia: bool) {
    let mut rows = vec![
        (1, Some("name:0"), 2),
        (2, Some("name:3"), 3),
        (4, Some("name:0"), 1),
        (5, Some("name:5"), 4),
        (6, Some("name:5"), 4),
        (7, None, 4),
    ];

    let product = ProductTable::new();
    let mut dag_test = DagTest::new(&product);
    dag_test.setup_ia(enable_ia);
    dag_test.insert_and_commit(&rows);

    let expect: Vec<_> = rows.drain(..5).collect();
    // for dag
    let req = DagSelect::from(&product)
        .limit(5)
        .start_ts(dag_test.get_ts())
        .build();
    let mut resp = dag_test.select_all(req, None);
    let mut row_count = 0;
    let spliter = DagChunkSpliter::new(resp.take_chunks().into(), 3);
    for (row, (id, name, cnt)) in spliter.zip(expect) {
        let name_datum = name.map(|s| s.as_bytes()).into();
        let expected_encoded = datum::encode_value(
            &mut EvalContext::default(),
            &[id.into(), name_datum, cnt.into()],
        )
        .unwrap();
        let result_encoded = datum::encode_value(&mut EvalContext::default(), &row).unwrap();
        assert_eq!(&*result_encoded, &*expected_encoded);
        row_count += 1;
    }
    assert_eq!(row_count, 5);
}

#[rstest]
#[case(false)]
#[case::ia(true)]
fn test_reverse(#[case] enable_ia: bool) {
    let mut rows = vec![
        (1, Some("name:0"), 2),
        (2, Some("name:3"), 3),
        (4, Some("name:0"), 1),
        (5, Some("name:5"), 4),
        (6, Some("name:5"), 4),
        (7, None, 4),
    ];

    let product = ProductTable::new();
    let mut dag_test = DagTest::new(&product);
    dag_test.setup_ia(enable_ia);
    dag_test.insert_and_commit(&rows);

    rows.reverse();

    let expect: Vec<_> = rows.drain(..5).collect();

    // for dag
    let req = DagSelect::from(&product)
        .limit(5)
        .order_by(&product["id"], true)
        .start_ts(dag_test.get_ts())
        .build();
    let mut resp = dag_test.select_all(req, None);
    let mut row_count = 0;
    let spliter = DagChunkSpliter::new(resp.take_chunks().into(), 3);
    for (row, (id, name, cnt)) in spliter.zip(expect) {
        let name_datum = name.map(|s| s.as_bytes()).into();
        let expected_encoded = datum::encode_value(
            &mut EvalContext::default(),
            &[id.into(), name_datum, cnt.into()],
        )
        .unwrap();
        let result_encoded = datum::encode_value(&mut EvalContext::default(), &row).unwrap();
        assert_eq!(&*result_encoded, &*expected_encoded);
        row_count += 1;
    }
    assert_eq!(row_count, 5);
}

#[rstest]
#[case(false)]
#[case::ia(true)]
fn test_limit_oom(#[case] enable_ia: bool) {
    let rows = vec![
        (1, Some("name:0"), 2),
        (2, Some("name:3"), 3),
        (4, Some("name:0"), 1),
        (5, Some("name:5"), 4),
        (6, Some("name:5"), 4),
        (7, None, 4),
    ];

    let product = ProductTable::new();
    let mut dag_test = DagTest::new(&product);
    dag_test.setup_ia(enable_ia);
    dag_test.insert_and_commit(&rows);

    // for dag
    let req = DagSelect::from_index(&product, &product["id"])
        .limit(100000000)
        .start_ts(dag_test.get_ts())
        .build();
    let mut resp = dag_test.select_all(req, Some(product["id"].index));
    let mut row_count = 0;
    let spliter = DagChunkSpliter::new(resp.take_chunks().into(), 1);
    for (row, (id, ..)) in spliter.zip(rows) {
        let expected_encoded =
            datum::encode_value(&mut EvalContext::default(), &[id.into()]).unwrap();
        let result_encoded = datum::encode_value(&mut EvalContext::default(), &row).unwrap();
        assert_eq!(&*result_encoded, &*expected_encoded);
        row_count += 1;
    }
    assert_eq!(row_count, 6);
}

#[rstest]
#[case(false)]
#[case::ia(true)]
fn test_order_by_pk_with_select_from_index(#[case] enable_ia: bool) {
    let mut rows = vec![
        (1008, Some("name:100"), 2),
        (1007, Some("name:103"), 3),
        (1006, Some("name:100"), 1),
        (1005, Some("name:106"), 4),
        (1004, Some("name:105"), 4),
        (1003, Some("name:104"), 4),
        (1002, None, 4),
    ];

    let product = ProductTable::new();
    let mut dag_test = DagTest::new(&product);
    dag_test.setup_ia(enable_ia);
    dag_test.insert_and_commit(&rows);

    let expect: Vec<_> = rows.drain(..5).collect();

    if enable_ia {
        // Insert more data to flush mem table.
        for i in 0..3 {
            let rows: Vec<_> = (i * 100..(i + 1) * 100)
                .map(|i| (i, format!("name:{}", i % 100), i))
                .collect();
            let rows: Vec<_> = rows
                .iter()
                .map(|(id, name, count)| (*id, Some(name.as_str()), *count))
                .collect();
            dag_test.insert_and_commit(&rows);
        }

        dag_test.perform_major_compaction();
    }

    // for dag
    let req = DagSelect::from_index(&product, &product["name"])
        .order_by(&product["id"], true)
        .limit(5)
        .start_ts(dag_test.get_ts())
        .build();
    let mut resp = dag_test.select_all(req, Some(product["name"].index));
    let mut row_count = 0;
    let spliter = DagChunkSpliter::new(resp.take_chunks().into(), 3);
    for (row, (id, name, cnt)) in spliter.zip(expect) {
        let name_datum = name.map(|s| s.as_bytes()).into();
        let expected_encoded = datum::encode_value(
            &mut EvalContext::default(),
            &[name_datum, cnt.into(), id.into()],
        )
        .unwrap();
        let result_encoded = datum::encode_value(&mut EvalContext::default(), &row).unwrap();
        assert_eq!(&*result_encoded, &*expected_encoded);
        row_count += 1;
    }
    assert_eq!(row_count, 5);
    dag_test.check_ia();
}

#[rstest]
#[case(false)]
#[case::ia(true)]
fn test_index(#[case] enable_ia: bool) {
    let rows = vec![
        (1, Some("name:0"), 2),
        (2, Some("name:3"), 3),
        (4, Some("name:0"), 1),
        (5, Some("name:5"), 4),
        (6, Some("name:5"), 4),
        (7, None, 4),
    ];

    let product = ProductTable::new();
    let mut dag_test = DagTest::new(&product);
    dag_test.setup_ia(enable_ia);
    dag_test.insert_and_commit(&rows);

    // for dag
    let req = DagSelect::from_index(&product, &product["id"])
        .start_ts(dag_test.get_ts())
        .build();
    let mut resp = dag_test.select_all(req, Some(product["id"].index));
    let mut row_count = 0;
    let spliter = DagChunkSpliter::new(resp.take_chunks().into(), 1);
    for (row, (id, ..)) in spliter.zip(rows) {
        let expected_encoded =
            datum::encode_value(&mut EvalContext::default(), &[id.into()]).unwrap();
        let result_encoded = datum::encode_value(&mut EvalContext::default(), &row).unwrap();
        assert_eq!(&*result_encoded, &*expected_encoded);
        row_count += 1;
    }
    assert_eq!(row_count, 6);
}

#[rstest]
#[case(false)]
#[case::ia(true)]
fn test_index_reverse_limit(#[case] enable_ia: bool) {
    let mut rows = vec![
        (1, Some("name:0"), 2),
        (2, Some("name:3"), 3),
        (4, Some("name:0"), 1),
        (5, Some("name:5"), 4),
        (6, Some("name:5"), 4),
        (7, None, 4),
    ];

    let product = ProductTable::new();
    let mut dag_test = DagTest::new(&product);
    dag_test.setup_ia(enable_ia);
    dag_test.insert_and_commit(&rows);

    rows.reverse();
    let expect: Vec<_> = rows.drain(..5).collect();

    // for dag
    let req = DagSelect::from_index(&product, &product["id"])
        .limit(5)
        .order_by(&product["id"], true)
        .start_ts(dag_test.get_ts())
        .build();

    let mut resp = dag_test.select_all(req, Some(product["id"].index));
    let mut row_count = 0;
    let spliter = DagChunkSpliter::new(resp.take_chunks().into(), 1);
    for (row, (id, ..)) in spliter.zip(expect) {
        let expected_encoded =
            datum::encode_value(&mut EvalContext::default(), &[id.into()]).unwrap();
        let result_encoded = datum::encode_value(&mut EvalContext::default(), &row).unwrap();
        assert_eq!(&*result_encoded, &*expected_encoded);
        row_count += 1;
    }
    assert_eq!(row_count, 5);
}

#[rstest]
#[case(false)]
#[case::ia(true)]
fn test_index_group_by(#[case] enable_ia: bool) {
    let rows = vec![
        (1, Some("name:0"), 2),
        (2, Some("name:2"), 3),
        (4, Some("name:0"), 1),
        (5, Some("name:1"), 4),
    ];

    let product = ProductTable::new();
    let mut dag_test = DagTest::new(&product);
    dag_test.setup_ia(enable_ia);
    dag_test.insert_and_commit(&rows);

    // for dag
    let req = DagSelect::from_index(&product, &product["name"])
        .group_by(&[&product["name"]])
        .output_offsets(Some(vec![0]))
        .start_ts(dag_test.get_ts())
        .build();

    let mut resp = dag_test.select_all(req, Some(product["name"].index));

    // should only have name:0, name:2 and name:1
    let mut row_count = 0;
    let spliter = DagChunkSpliter::new(resp.take_chunks().into(), 1);
    let mut results = spliter.collect::<Vec<Vec<Datum>>>();
    sort_by!(results, 0, Bytes);
    for (row, name) in results.iter().zip(&[b"name:0", b"name:1", b"name:2"]) {
        let expected_encoded =
            datum::encode_value(&mut EvalContext::default(), &[Datum::Bytes(name.to_vec())])
                .unwrap();
        let result_encoded = datum::encode_value(&mut EvalContext::default(), row).unwrap();
        assert_eq!(&*result_encoded, &*expected_encoded);
        row_count += 1;
    }
    assert_eq!(row_count, 3);
}

#[rstest]
#[case(false)]
#[case::ia(true)]
fn test_index_aggr_count(#[case] enable_ia: bool) {
    let rows = vec![
        (1, Some("name:0"), 2),
        (2, Some("name:3"), 3),
        (4, Some("name:0"), 1),
        (5, Some("name:5"), 4),
        (6, Some("name:5"), 4),
        (7, None, 4),
    ];

    let product = ProductTable::new();
    let mut dag_test = DagTest::new(&product);
    dag_test.setup_ia(enable_ia);
    dag_test.insert_and_commit(&rows);

    // for dag
    let req = DagSelect::from_index(&product, &product["name"])
        .count(&product["id"])
        .output_offsets(Some(vec![0]))
        .start_ts(dag_test.get_ts())
        .build();
    let mut resp = dag_test.select_all(req, Some(product["name"].index));
    let mut spliter = DagChunkSpliter::new(resp.take_chunks().into(), 1);
    let expected_encoded = datum::encode_value(
        &mut EvalContext::default(),
        &[Datum::U64(rows.len() as u64)],
    )
    .unwrap();
    let ret_data = spliter.next();
    assert_eq!(ret_data.is_some(), true);
    let result_encoded =
        datum::encode_value(&mut EvalContext::default(), &ret_data.unwrap()).unwrap();
    assert_eq!(&*result_encoded, &*expected_encoded);
    assert_eq!(spliter.next().is_none(), true);

    let exp = vec![
        (Datum::Null, 1),
        (Datum::Bytes(b"name:0".to_vec()), 2),
        (Datum::Bytes(b"name:3".to_vec()), 1),
        (Datum::Bytes(b"name:5".to_vec()), 2),
    ];
    // for dag
    let req = DagSelect::from_index(&product, &product["name"])
        .count(&product["id"])
        .group_by(&[&product["name"]])
        .output_offsets(Some(vec![0, 1]))
        .start_ts(dag_test.get_ts())
        .build();
    resp = dag_test.select_all(req, Some(product["name"].index));
    let mut row_count = 0;
    let exp_len = exp.len();
    let spliter = DagChunkSpliter::new(resp.take_chunks().into(), 2);
    let mut results = spliter.collect::<Vec<Vec<Datum>>>();
    sort_by!(results, 1, Bytes);
    for (row, (name, cnt)) in results.iter().zip(exp) {
        let expected_datum = vec![Datum::U64(cnt), name];
        let expected_encoded =
            datum::encode_value(&mut EvalContext::default(), &expected_datum).unwrap();
        let result_encoded = datum::encode_value(&mut EvalContext::default(), row).unwrap();
        assert_eq!(&*result_encoded, &*expected_encoded);
        row_count += 1;
    }
    assert_eq!(row_count, exp_len);

    let exp = vec![
        (vec![Datum::Null, Datum::I64(4)], 1),
        (vec![Datum::Bytes(b"name:0".to_vec()), Datum::I64(1)], 1),
        (vec![Datum::Bytes(b"name:0".to_vec()), Datum::I64(2)], 1),
        (vec![Datum::Bytes(b"name:3".to_vec()), Datum::I64(3)], 1),
        (vec![Datum::Bytes(b"name:5".to_vec()), Datum::I64(4)], 2),
    ];
    let req = DagSelect::from_index(&product, &product["name"])
        .count(&product["id"])
        .group_by(&[&product["name"], &product["count"]])
        .start_ts(dag_test.get_ts())
        .build();
    resp = dag_test.select_all(req, Some(product["name"].index));
    let mut row_count = 0;
    let exp_len = exp.len();
    let spliter = DagChunkSpliter::new(resp.take_chunks().into(), 3);
    let mut results = spliter.collect::<Vec<Vec<Datum>>>();
    sort_by!(results, 1, Bytes);
    for (row, (gk_data, cnt)) in results.iter().zip(exp) {
        let mut expected_datum = vec![Datum::U64(cnt)];
        expected_datum.extend_from_slice(gk_data.as_slice());
        let expected_encoded =
            datum::encode_value(&mut EvalContext::default(), &expected_datum).unwrap();
        let result_encoded = datum::encode_value(&mut EvalContext::default(), row).unwrap();
        assert_eq!(&*result_encoded, &*expected_encoded);
        row_count += 1;
    }
    assert_eq!(row_count, exp_len);
}

#[rstest]
#[case(false)]
#[case::ia(true)]
fn test_index_aggr_first(#[case] enable_ia: bool) {
    let rows = vec![
        (1, Some("name:0"), 2),
        (2, Some("name:3"), 3),
        (4, Some("name:0"), 1),
        (5, Some("name:5"), 4),
        (6, Some("name:5"), 4),
        (7, None, 4),
    ];

    let product = ProductTable::new();
    let mut dag_test = DagTest::new(&product);
    dag_test.setup_ia(enable_ia);
    dag_test.insert_and_commit(&rows);

    let exp = vec![
        (Datum::Null, 7),
        (Datum::Bytes(b"name:0".to_vec()), 4),
        (Datum::Bytes(b"name:3".to_vec()), 2),
        (Datum::Bytes(b"name:5".to_vec()), 5),
    ];
    // for dag
    let req = DagSelect::from_index(&product, &product["name"])
        .first(&product["id"])
        .group_by(&[&product["name"]])
        .output_offsets(Some(vec![0, 1]))
        .start_ts(dag_test.get_ts())
        .build();
    let mut resp = dag_test.select_all(req, Some(product["name"].index));
    let mut row_count = 0;
    let exp_len = exp.len();
    let spliter = DagChunkSpliter::new(resp.take_chunks().into(), 2);
    let mut results = spliter.collect::<Vec<Vec<Datum>>>();
    sort_by!(results, 1, Bytes);
    for (row, (name, id)) in results.iter().zip(exp) {
        let expected_datum = vec![Datum::I64(id), name];
        let expected_encoded =
            datum::encode_value(&mut EvalContext::default(), &expected_datum).unwrap();
        let result_encoded = datum::encode_value(&mut EvalContext::default(), row).unwrap();

        assert_eq!(
            &*result_encoded, &*expected_encoded,
            "exp: {:?}, got: {:?}",
            expected_datum, row
        );
        assert_eq!(&*result_encoded, &*expected_encoded);
        row_count += 1;
    }
    assert_eq!(row_count, exp_len);
}

#[rstest]
#[case(false)]
#[case::ia(true)]
fn test_index_aggr_avg(#[case] enable_ia: bool) {
    let rows = vec![
        (1, Some("name:0"), 2),
        (2, Some("name:3"), 3),
        (4, Some("name:0"), 1),
        (5, Some("name:5"), 4),
        (6, Some("name:5"), 4),
        (7, None, 4),
    ];

    let product = ProductTable::new();
    let mut dag_test = DagTest::new(&product);
    dag_test.setup_ia(enable_ia);
    dag_test.insert_and_commit(&rows);

    let mut txn = Txn::new();
    let mut row_cache = dag_test.get_row_cache();
    let mut container = row_cache.container();

    txn.begin(dag_test.get_ts());

    row_cache
        .add_col(&mut container, &product["id"], Datum::I64(8))
        .add_col(
            &mut container,
            &product["name"],
            Datum::Bytes(b"name:4".to_vec()),
        )
        .add_col(&mut container, &product["count"], Datum::Null)
        .push(container);

    txn.prewrite(dag_test.get_inserter(), row_cache);
    txn.commit();

    let exp = vec![
        (Datum::Null, (Datum::Dec(4.into()), 1)),
        (Datum::Bytes(b"name:0".to_vec()), (Datum::Dec(3.into()), 2)),
        (Datum::Bytes(b"name:3".to_vec()), (Datum::Dec(3.into()), 1)),
        (Datum::Bytes(b"name:4".to_vec()), (Datum::Null, 0)),
        (Datum::Bytes(b"name:5".to_vec()), (Datum::Dec(8.into()), 2)),
    ];
    // for dag
    let req = DagSelect::from_index(&product, &product["name"])
        .avg(&product["count"])
        .group_by(&[&product["name"]])
        .start_ts(dag_test.get_ts())
        .build();
    let mut resp = dag_test.select_all(req, Some(product["name"].index));
    let mut row_count = 0;
    let exp_len = exp.len();
    let spliter = DagChunkSpliter::new(resp.take_chunks().into(), 3);
    let mut results = spliter.collect::<Vec<Vec<Datum>>>();
    sort_by!(results, 2, Bytes);
    for (row, (name, (sum, cnt))) in results.iter().zip(exp) {
        let expected_datum = vec![Datum::U64(cnt), sum, name];
        let expected_encoded =
            datum::encode_value(&mut EvalContext::default(), &expected_datum).unwrap();
        let result_encoded = datum::encode_value(&mut EvalContext::default(), row).unwrap();
        assert_eq!(&*result_encoded, &*expected_encoded);
        row_count += 1;
    }
    assert_eq!(row_count, exp_len);
}

#[rstest]
#[case(false)]
#[case::ia(true)]
fn test_index_aggr_sum(#[case] enable_ia: bool) {
    let rows = vec![
        (1, Some("name:0"), 2),
        (2, Some("name:3"), 3),
        (4, Some("name:0"), 1),
        (5, Some("name:5"), 4),
        (6, Some("name:5"), 4),
        (7, None, 4),
    ];

    let product = ProductTable::new();
    let mut dag_test = DagTest::new(&product);
    dag_test.setup_ia(enable_ia);
    dag_test.insert_and_commit(&rows);

    let exp = vec![
        (Datum::Null, 4),
        (Datum::Bytes(b"name:0".to_vec()), 3),
        (Datum::Bytes(b"name:3".to_vec()), 3),
        (Datum::Bytes(b"name:5".to_vec()), 8),
    ];
    // for dag
    let req = DagSelect::from_index(&product, &product["name"])
        .sum(&product["count"])
        .group_by(&[&product["name"]])
        .output_offsets(Some(vec![0, 1]))
        .start_ts(dag_test.get_ts())
        .build();
    let mut resp = dag_test.select_all(req, Some(product["name"].index));
    let mut row_count = 0;
    let exp_len = exp.len();
    let spliter = DagChunkSpliter::new(resp.take_chunks().into(), 2);
    let mut results = spliter.collect::<Vec<Vec<Datum>>>();
    sort_by!(results, 1, Bytes);
    for (row, (name, cnt)) in results.iter().zip(exp) {
        let expected_datum = vec![Datum::Dec(cnt.into()), name];
        let expected_encoded =
            datum::encode_value(&mut EvalContext::default(), &expected_datum).unwrap();
        let result_encoded = datum::encode_value(&mut EvalContext::default(), row).unwrap();
        assert_eq!(&*result_encoded, &*expected_encoded);
        row_count += 1;
    }
    assert_eq!(row_count, exp_len);
}

#[rstest]
#[case(false)]
#[case::ia(true)]
fn test_index_aggr_extre(#[case] enable_ia: bool) {
    let rows = vec![
        (1, Some("name:0"), 2),
        (2, Some("name:3"), 3),
        (4, Some("name:0"), 1),
        (5, Some("name:5"), 4),
        (6, Some("name:5"), 5),
        (7, None, 4),
    ];

    let product = ProductTable::new();
    let mut dag_test = init_with_data(&product, &rows, enable_ia);

    let mut txn = Txn::new();
    let mut row_cache = dag_test.get_row_cache();

    txn.begin(dag_test.get_ts());

    for &(id, name) in &[(8, b"name:5"), (9, b"name:6")] {
        let mut container = row_cache.container();

        row_cache
            .add_col(&mut container, &product["id"], Datum::I64(id))
            .add_col(
                &mut container,
                &product["name"],
                Datum::Bytes(name.to_vec()),
            )
            .add_col(&mut container, &product["count"], Datum::Null)
            .push(container);
    }

    txn.prewrite(dag_test.get_inserter(), row_cache);
    txn.commit();

    let exp = vec![
        (Datum::Null, Datum::I64(4), Datum::I64(4)),
        (
            Datum::Bytes(b"name:0".to_vec()),
            Datum::I64(2),
            Datum::I64(1),
        ),
        (
            Datum::Bytes(b"name:3".to_vec()),
            Datum::I64(3),
            Datum::I64(3),
        ),
        (
            Datum::Bytes(b"name:5".to_vec()),
            Datum::I64(5),
            Datum::I64(4),
        ),
        (Datum::Bytes(b"name:6".to_vec()), Datum::Null, Datum::Null),
    ];
    // for dag
    let req = DagSelect::from_index(&product, &product["name"])
        .max(&product["count"])
        .min(&product["count"])
        .group_by(&[&product["name"]])
        .start_ts(dag_test.get_ts())
        .build();
    let mut resp = handle_select(&mut dag_test, req, Some(product["name"].index));
    let mut row_count = 0;
    let exp_len = exp.len();
    let spliter = DagChunkSpliter::new(resp.take_chunks().into(), 3);
    let mut results = spliter.collect::<Vec<Vec<Datum>>>();
    sort_by!(results, 2, Bytes);
    for (row, (name, max, min)) in results.iter().zip(exp) {
        let expected_datum = vec![max, min, name];
        let expected_encoded =
            datum::encode_value(&mut EvalContext::default(), &expected_datum).unwrap();
        let result_encoded = datum::encode_value(&mut EvalContext::default(), row).unwrap();
        assert_eq!(&*result_encoded, &*expected_encoded);
        row_count += 1;
    }
    assert_eq!(row_count, exp_len);
}

#[rstest]
#[case(false)]
#[case::ia(true)]
fn test_where(#[case] enable_ia: bool) {
    use tidb_query_datatype::{FieldTypeAccessor, FieldTypeTp};

    let rows = vec![
        (1, Some("name:0"), 2),
        (2, Some("name:4"), 3),
        (4, Some("name:3"), 1),
        (5, Some("name:1"), 4),
    ];

    let product = ProductTable::new();
    let mut endpoint = init_with_data(&product, &rows, enable_ia);
    let cols = product.columns_info();
    let cond = {
        let mut col = Expr::default();
        col.set_tp(tipb::ExprType::ColumnRef);
        let count_offset = test_coprocessor::offset_for_column(&cols, product["count"].id);
        col.mut_val().write_i64(count_offset).unwrap();
        col.mut_field_type()
            .as_mut_accessor()
            .set_tp(FieldTypeTp::LongLong);

        let mut value = Expr::default();
        value.set_tp(tipb::ExprType::String);
        value.set_val(String::from("2").into_bytes());
        value
            .mut_field_type()
            .as_mut_accessor()
            .set_tp(FieldTypeTp::VarString);

        let mut right = Expr::default();
        right.set_tp(tipb::ExprType::ScalarFunc);
        right.set_sig(tipb::ScalarFuncSig::CastStringAsInt);
        right
            .mut_field_type()
            .as_mut_accessor()
            .set_tp(FieldTypeTp::LongLong);
        right.mut_children().push(value);

        let mut cond = Expr::default();
        cond.set_tp(tipb::ExprType::ScalarFunc);
        cond.set_sig(tipb::ScalarFuncSig::LtInt);
        cond.mut_field_type()
            .as_mut_accessor()
            .set_tp(FieldTypeTp::LongLong);
        cond.mut_children().push(col);
        cond.mut_children().push(right);
        cond
    };

    let req = DagSelect::from(&product)
        .where_expr(cond)
        .start_ts(endpoint.get_ts())
        .build();
    let mut resp = handle_select(&mut endpoint, req, None);
    let mut spliter = DagChunkSpliter::new(resp.take_chunks().into(), 3);
    let row = spliter.next().unwrap();
    let (id, name, cnt) = rows[2];
    let name_datum = name.map(|s| s.as_bytes()).into();
    let expected_encoded = datum::encode_value(
        &mut EvalContext::default(),
        &[Datum::I64(id), name_datum, cnt.into()],
    )
    .unwrap();
    let result_encoded = datum::encode_value(&mut EvalContext::default(), &row).unwrap();
    assert_eq!(&*result_encoded, &*expected_encoded);
    assert_eq!(spliter.next().is_none(), true);
}

#[rstest]
#[case(false)]
#[case::ia(true)]
fn test_handle_truncate(#[case] enable_ia: bool) {
    use tidb_query_datatype::{FieldTypeAccessor, FieldTypeTp};

    let rows = vec![
        (1, Some("name:0"), 2),
        (2, Some("name:4"), 3),
        (4, Some("name:3"), 1),
        (5, Some("name:1"), 4),
    ];

    let product = ProductTable::new();
    let mut endpoint = init_with_data(&product, &rows, enable_ia);
    let cols = product.columns_info();
    let cases = vec![
        {
            // count > "2x"
            let mut col = Expr::default();
            col.set_tp(ExprType::ColumnRef);
            col.mut_field_type()
                .as_mut_accessor()
                .set_tp(FieldTypeTp::LongLong);
            let count_offset = offset_for_column(&cols, product["count"].id);
            col.mut_val().write_i64(count_offset).unwrap();

            // "2x" will be truncated.
            let mut value = Expr::default();
            value
                .mut_field_type()
                .as_mut_accessor()
                .set_tp(FieldTypeTp::String);
            value.set_tp(ExprType::String);
            value.set_val(String::from("2x").into_bytes());

            let mut right = Expr::default();
            right
                .mut_field_type()
                .as_mut_accessor()
                .set_tp(FieldTypeTp::LongLong);
            right.set_tp(ExprType::ScalarFunc);
            right.set_sig(ScalarFuncSig::CastStringAsInt);
            right.mut_children().push(value);

            let mut cond = Expr::default();
            cond.mut_field_type()
                .as_mut_accessor()
                .set_tp(FieldTypeTp::LongLong);
            cond.set_tp(ExprType::ScalarFunc);
            cond.set_sig(ScalarFuncSig::LtInt);
            cond.mut_children().push(col);
            cond.mut_children().push(right);
            cond
        },
        {
            // id
            let mut col_id = Expr::default();
            col_id
                .mut_field_type()
                .as_mut_accessor()
                .set_tp(FieldTypeTp::LongLong);
            col_id.set_tp(ExprType::ColumnRef);
            let id_offset = offset_for_column(&cols, product["id"].id);
            col_id.mut_val().write_i64(id_offset).unwrap();

            // "3x" will be truncated.
            let mut value = Expr::default();
            value
                .mut_field_type()
                .as_mut_accessor()
                .set_tp(FieldTypeTp::String);
            value.set_tp(ExprType::String);
            value.set_val(String::from("3x").into_bytes());

            let mut int_3 = Expr::default();
            int_3
                .mut_field_type()
                .as_mut_accessor()
                .set_tp(FieldTypeTp::LongLong);
            int_3.set_tp(ExprType::ScalarFunc);
            int_3.set_sig(ScalarFuncSig::CastStringAsInt);
            int_3.mut_children().push(value);

            // count
            let mut col_count = Expr::default();
            col_count
                .mut_field_type()
                .as_mut_accessor()
                .set_tp(FieldTypeTp::LongLong);
            col_count.set_tp(ExprType::ColumnRef);
            let count_offset = offset_for_column(&cols, product["count"].id);
            col_count.mut_val().write_i64(count_offset).unwrap();

            // "3x" + count
            let mut plus = Expr::default();
            plus.mut_field_type()
                .as_mut_accessor()
                .set_tp(FieldTypeTp::LongLong);
            plus.set_tp(ExprType::ScalarFunc);
            plus.set_sig(ScalarFuncSig::PlusInt);
            plus.mut_children().push(int_3);
            plus.mut_children().push(col_count);

            // id = "3x" + count
            let mut cond = Expr::default();
            cond.mut_field_type()
                .as_mut_accessor()
                .set_tp(FieldTypeTp::LongLong);
            cond.set_tp(ExprType::ScalarFunc);
            cond.set_sig(ScalarFuncSig::EqInt);
            cond.mut_children().push(col_id);
            cond.mut_children().push(plus);
            cond
        },
    ];

    let start_ts = endpoint.get_ts();
    for cond in cases {
        // Ignore truncate error.
        let req = DagSelect::from(&product)
            .where_expr(cond.clone())
            .start_ts(start_ts)
            .build_with(Context::default(), &[FLAG_IGNORE_TRUNCATE]);
        let resp = handle_select(&mut endpoint, req, None);
        assert!(!resp.has_error());
        assert!(resp.get_warnings().is_empty());

        // truncate as warning
        let req = DagSelect::from(&product)
            .where_expr(cond.clone())
            .start_ts(start_ts)
            .build_with(Context::default(), &[FLAG_TRUNCATE_AS_WARNING]);
        let mut resp = handle_select(&mut endpoint, req, None);
        assert!(!resp.has_error());
        assert!(!resp.get_warnings().is_empty());
        // check data
        let mut spliter = DagChunkSpliter::new(resp.take_chunks().into(), 3);
        let row = spliter.next().unwrap();
        let (id, name, cnt) = rows[2];
        let name_datum = name.map(|s| s.as_bytes()).into();
        let expected_encoded = datum::encode_value(
            &mut EvalContext::default(),
            &[Datum::I64(id), name_datum, cnt.into()],
        )
        .unwrap();
        let result_encoded = datum::encode_value(&mut EvalContext::default(), &row).unwrap();
        assert_eq!(&*result_encoded, &*expected_encoded);
        assert_eq!(spliter.next().is_none(), true);

        // Do NOT ignore truncate error.
        let req = DagSelect::from(&product)
            .where_expr(cond.clone())
            .start_ts(start_ts)
            .build();
        let resp = handle_select(&mut endpoint, req, None);
        assert!(resp.has_error());
        assert!(resp.get_warnings().is_empty());
    }
}

#[rstest]
#[case(false)]
#[case::ia(true)]
fn test_default_val(#[case] enable_ia: bool) {
    let mut rows = vec![
        (1, Some("name:0"), 2),
        (2, Some("name:3"), 3),
        (4, Some("name:0"), 1),
        (5, Some("name:5"), 4),
        (6, Some("name:5"), 4),
        (7, None, 4),
    ];

    let product = ProductTable::new();
    let added = ColumnBuilder::new()
        .col_type(TYPE_LONG)
        .default(Datum::I64(3))
        .build();
    let mut tbl = TableBuilder::new()
        .add_col("id", product["id"].clone())
        .add_col("name", product["name"].clone())
        .add_col("count", product["count"].clone())
        .add_col("added", added)
        .build();
    tbl.id = product.id;

    let mut endpoint = init_with_data(&product, &rows, enable_ia);
    let expect: Vec<_> = rows.drain(..5).collect();
    let req = DagSelect::from(&tbl)
        .limit(5)
        .start_ts(endpoint.get_ts())
        .build();
    let mut resp = handle_select(&mut endpoint, req, None);
    let mut row_count = 0;
    let spliter = DagChunkSpliter::new(resp.take_chunks().into(), 4);
    for (row, (id, name, cnt)) in spliter.zip(expect) {
        let name_datum = name.map(|s| s.as_bytes()).into();
        let expected_encoded = datum::encode_value(
            &mut EvalContext::default(),
            &[id.into(), name_datum, cnt.into(), Datum::I64(3)],
        )
        .unwrap();
        let result_encoded = datum::encode_value(&mut EvalContext::default(), &row).unwrap();
        assert_eq!(&*result_encoded, &*expected_encoded);
        row_count += 1;
    }
    assert_eq!(row_count, 5);
}

#[rstest]
#[case(false)]
#[case::ia(true)]
fn test_output_offsets(#[case] enable_ia: bool) {
    let rows = vec![
        (1, Some("name:0"), 2),
        (2, Some("name:4"), 3),
        (4, Some("name:3"), 1),
        (5, Some("name:1"), 4),
    ];

    let product = ProductTable::new();
    let mut endpoint = init_with_data(&product, &rows, enable_ia);

    let req = DagSelect::from(&product)
        .output_offsets(Some(vec![1]))
        .start_ts(endpoint.get_ts())
        .build();
    let mut resp = handle_select(&mut endpoint, req, None);
    let spliter = DagChunkSpliter::new(resp.take_chunks().into(), 1);
    for (row, (_, name, _)) in spliter.zip(rows) {
        let name_datum = name.map(|s| s.as_bytes()).into();
        let expected_encoded =
            datum::encode_value(&mut EvalContext::default(), &[name_datum]).unwrap();
        let result_encoded = datum::encode_value(&mut EvalContext::default(), &row).unwrap();
        assert_eq!(&*result_encoded, &*expected_encoded);
    }
}

#[rstest]
#[case(false)]
#[case::ia(true)]
fn test_output_counts(#[case] enable_ia: bool) {
    let rows = vec![
        (1, Some("name:0"), 2),
        (2, Some("name:4"), 3),
        (4, Some("name:3"), 1),
        (5, Some("name:1"), 4),
    ];

    let product = ProductTable::new();
    let mut endpoint = init_with_data(&product, &rows, enable_ia);

    let req = DagSelect::from(&product)
        .start_ts(endpoint.get_ts())
        .build();
    let resp = handle_select(&mut endpoint, req, None);
    assert_eq!(resp.get_output_counts(), &[rows.len() as i64]);
}

#[test]
fn test_memory_limiter() {
    let product = ProductTable::new();
    let mut dag_test = DagTest::new(&product);
    dag_test.insert_rows(1001);

    let mut col_req = tipb::AnalyzeColumnsReq::default();
    col_req.set_columns_info(dag_test.table.columns_info().into());

    let mut analyze_req = tipb::AnalyzeReq::default();
    analyze_req.set_tp(tipb::AnalyzeType::TypeColumn);
    analyze_req.set_col_req(col_req);

    let mut req = coppb::Request::default();
    req.set_context(Default::default());
    req.set_start_ts(dag_test.get_ts().into_inner());

    let select_key_ranges = vec![dag_test.get_key_range(10, 20)];

    req.set_ranges(select_key_ranges.clone().into());
    req.set_tp(REQ_TYPE_ANALYZE);
    req.set_data(analyze_req.write_to_bytes().unwrap());

    let snapshot = dag_test.fetch_snapshot(dag_test.get_ts().into_inner(), select_key_ranges);

    // The snapshot size is sensitive to compaction and can vary across different
    // environments. Derive the required limiter capacity from a baseline
    // snapshot construction to avoid brittle magic numbers.
    let tag = cloud_worker::get_cop_req_tag(&req);
    let required_cap = {
        let limiter = MemoryLimiter::new(u64::MAX, None);
        let f = tikv_util::init_task_local(async {
            let (_snap_access, guard) = SnapAccess::construct_snapshot(
                &tag,
                &dag_test.snap_ctx,
                &snapshot.memtable_rows,
                &snapshot.cs,
                limiter.clone(),
            )
            .await
            .unwrap();
            let required_cap = limiter.used();
            drop(guard);
            required_cap
        });
        dag_test.ctx.rt.block_on(f)
    };
    assert!(required_cap > 0);

    dag_test.set_memory_limiter_cap(required_cap - 1);
    let err = dag_test.execute(snapshot.clone(), req.clone()).unwrap_err();
    assert!(err.to_string().contains("memory limit exceeded"));

    dag_test.set_memory_limiter_cap(required_cap);
    dag_test.execute(snapshot, req).unwrap();
}

#[test]
fn test_deadline() {
    let product = ProductTable::new();
    let mut dag_test = DagTest::new(&product);
    dag_test.insert_rows(10000);

    let select_key_range = dag_test.get_key_range_all();
    let snapshot = dag_test.fetch_snapshot(dag_test.get_ts().into_inner(), vec![select_key_range]);

    let mut req = {
        DagSelect::from(&product)
            .output_offsets(Some(vec![0, 1, 2]))
            .key_ranges(vec![dag_test.get_key_range_all()])
            .start_ts(dag_test.get_ts())
            .build()
    };
    // set a long max execution duration to avoid being affected by other deadline
    // mechanism.
    req.mut_context().set_max_execution_duration_ms(60 * 1000);

    dag_test.max_handle_duration = Duration::from_millis(1);
    match dag_test.execute(snapshot.clone(), req.clone()) {
        Err(CopError::DeadlineExceeded) => info!("got expected deadline exceeded error"),
        Ok(_) | Err(_) => panic!("expected to fail due to deadline exceeded"),
    }

    dag_test.max_handle_duration = Duration::from_secs(1);
    match dag_test.execute(snapshot, req) {
        Ok(_) => {}
        Err(e) => panic!("unexpected error: {:?}", e),
    }
}

pub(crate) struct RowCache<'a>(&'a Table, Vec<BTreeMap<i64, Datum>>);

impl<'a> RowCache<'a> {
    pub fn new(table: &'a Table) -> Self {
        Self(table, vec![])
    }

    fn push(&mut self, container: BTreeMap<i64, Datum>) {
        self.rows().push(container);
    }

    #[must_use]
    fn add_col(
        &mut self,
        container: &mut BTreeMap<i64, Datum>,
        col: &Column,
        value: Datum,
    ) -> &mut Self {
        assert!(self.table().column_by_id(col.id).is_some());
        container.insert(col.id, value);
        self
    }

    pub fn add_row(&mut self, row: &(i64, Option<&str>, i64)) -> &mut Self {
        let table = self.0;
        let mut container = self.container();

        self.add_col(&mut container, &table["id"], Datum::I64(row.0))
            .add_col(
                &mut container,
                &table["name"],
                row.1.map(str::as_bytes).into(),
            )
            .add_col(&mut container, &table["count"], Datum::I64(row.2))
            .push(container);
        self
    }

    pub fn add_rows(&mut self, rows: &[(i64, Option<&str>, i64)]) -> &Self {
        for row in rows {
            self.add_row(row);
        }
        self
    }

    #[must_use]
    fn container(&self) -> BTreeMap<i64, Datum> {
        BTreeMap::<i64, Datum>::new()
    }

    #[must_use]
    fn table(&self) -> &'a Table {
        self.0
    }

    #[must_use]
    fn rows(&mut self) -> &mut Vec<BTreeMap<i64, Datum>> {
        &mut self.1
    }
}

pub struct Insert<'a> {
    client: &'a mut ClusterClient,
    use_txn_file: bool,
}

impl<'a> Insert<'a> {
    pub fn new(client: &'a mut ClusterClient, use_txn_file: bool) -> Self {
        Self {
            client,
            use_txn_file,
        }
    }

    fn prewrite(
        &mut self,
        start_ts: txn_types::TimeStamp,
        mut row_cache: RowCache<'_>,
    ) -> TxnMutations {
        assert!(!row_cache.rows().is_empty());

        let mut mutations = vec![];
        let table = row_cache.table();

        for row in row_cache.rows() {
            let handle = row
                .get(&table.handle_id)
                .cloned()
                .unwrap_or_else(|| Datum::I64(next_id()));

            let key = add_txn_prefix(&table::encode_row_key(table.id, handle.i64()));
            let keys: Vec<_> = row.keys().cloned().collect();
            let values: Vec<_> = row.values().cloned().collect();
            let value = table::encode_row(&mut EvalContext::default(), values, &keys).unwrap();
            let mut m = Mutation::default();

            m.set_op(kvproto::kvrpcpb::Op::Put);
            m.set_key(key.to_vec());
            m.set_value(value.to_vec());

            mutations.push(m);

            for (&id, idxs) in &table.idxs {
                let mut v: Vec<_> = idxs.iter().map(|id| row[id].clone()).collect();

                v.push(handle.clone());

                let encoded = datum::encode_key(&mut EvalContext::default(), &v).unwrap();
                let idx_key = add_txn_prefix(&table::encode_index_seek_key(table.id, id, &encoded));
                let mut m = Mutation::default();

                m.set_op(kvproto::kvrpcpb::Op::Put);
                m.set_key(idx_key.to_vec());
                m.set_value(vec![0]);

                mutations.push(m);
            }
        }

        mutations.sort_by(|a, b| a.key.cmp(&b.key));

        let write_method = if self.use_txn_file {
            TxnWriteMethod::FileBased
        } else {
            TxnWriteMethod::Normal
        };
        let txn_muts = block_on(TxnMutations::build(
            mutations,
            write_method,
            self.client.txn_file_helper(),
        ))
        .unwrap();
        self.client
            .kv_prewrite(txn_muts.primary(), None, txn_muts.clone(), start_ts)
            .expect("kv_prewrite");
        txn_muts
    }

    fn execute(mut self, row_cache: RowCache<'_>) -> txn_types::TimeStamp {
        let start_ts = self.client.get_ts();
        let txn_muts = self.prewrite(start_ts, row_cache);

        let commit_ts = self.client.get_ts();
        self.client
            .kv_commit(txn_muts, start_ts, commit_ts, false)
            .unwrap()
    }

    pub fn commit(
        &mut self,
        start_ts: txn_types::TimeStamp,
        mutations: &[Mutation],
    ) -> txn_types::TimeStamp {
        // TODO: support txn file
        assert!(!self.use_txn_file);

        self.client.put_commit(start_ts, mutations).unwrap()
    }
}

pub struct Delete<'a> {
    client: &'a mut ClusterClient,
}

impl<'a> Delete<'a> {
    pub fn new(client: &'a mut ClusterClient) -> Self {
        Self { client }
    }

    fn prewrite(
        &mut self,
        start_ts: txn_types::TimeStamp,
        mut row_cache: RowCache<'_>,
    ) -> Vec<Mutation> {
        let mut total_mutations = vec![];
        let table = row_cache.table();

        for row in row_cache.rows() {
            let handle = row
                .get(&table.handle_id)
                .cloned()
                .unwrap_or_else(|| Datum::I64(next_id()));

            let key = table::encode_row_key(table.id, handle.i64());
            let mut mutations = vec![];
            let mut m = Mutation::default();

            m.set_op(kvproto::kvrpcpb::Op::Del);
            m.set_key(key.to_vec());
            mutations.push(m);

            for (&id, idx_cols) in &table.idxs {
                let mut v: Vec<_> = idx_cols.iter().map(|id| row[id].clone()).collect();

                v.push(handle.clone());

                let encoded = datum::encode_key(&mut EvalContext::default(), &v).unwrap();
                let idx_key = table::encode_index_seek_key(table.id, id, &encoded);
                let mut mutations = vec![];
                let mut m = Mutation::default();

                m.set_op(kvproto::kvrpcpb::Op::Del);
                m.set_key(idx_key.to_vec());

                mutations.push(m);
            }

            total_mutations.extend(mutations.to_owned());
            let txn_muts = TxnMutations::from_normal(mutations.clone());
            self.client
                .kv_prewrite(txn_muts.primary(), None, txn_muts, start_ts)
                .expect("kv_prewrite");
        }

        total_mutations
    }

    fn execute(&mut self, row_cache: RowCache<'_>) {
        let start_ts = self.client.get_ts();
        let mutations = self.prewrite(start_ts, row_cache);
        self.client.del_table_rows_commit(start_ts, &mutations);
    }

    pub fn commit(&mut self, start_ts: txn_types::TimeStamp, mutations: &[Mutation]) {
        self.client.del_table_rows_commit(start_ts, mutations);
    }
}

#[derive(Debug, Clone)]
pub struct DagTestSnapshot {
    memtable_rows: Vec<u8>,
    cs: Vec<u8>,
    ctx: kvproto::kvrpcpb::Context,
}

impl DagTestSnapshot {
    fn print_to_info(&self, txn_chunk_manager: &TxnChunkManager) {
        let mem_tbls = block_on(SnapAccess::construct_memtables(
            0,
            0,
            &self.memtable_rows,
            txn_chunk_manager,
            None,
        ))
        .unwrap();
        let rows_count = mem_tbls
            .iter()
            .map(|tbl| tbl.get_cf(WRITE_CF).size())
            .sum::<usize>();
        let mut change_set = kvenginepb::ChangeSet::default();
        change_set.merge_from_bytes(&self.cs).unwrap();
        info!(
            "changeset: {:?}, ctx: {:?}, rows.len: {}",
            self.cs, self.ctx, rows_count
        );
    }
}

#[derive(Default)]
pub(crate) enum Dml<'a> {
    Ins(Insert<'a>),
    Del(Delete<'a>),
    #[default]
    Empty,
}

pub(crate) struct Txn<'a> {
    started: bool,
    committed: bool,
    start_ts: txn_types::TimeStamp,
    prewrites: Vec<(Dml<'a>, Vec<Mutation>)>,
}

impl<'a> Txn<'a> {
    pub fn new() -> Self {
        Self {
            started: false,
            committed: false,
            start_ts: txn_types::TimeStamp::default(),
            prewrites: vec![],
        }
    }

    /// For auto-commit
    fn auto_commit(dml: Dml<'_>, row_cache: RowCache<'_>) {
        match dml {
            Dml::Ins(inserter) => {
                let _ = inserter.execute(row_cache);
            }
            Dml::Del(mut deleter) => {
                deleter.execute(row_cache);
            }
            Dml::Empty => panic!("Dml can't be Empty"),
        }
    }

    pub fn begin(&mut self, start_ts: txn_types::TimeStamp) -> &Self {
        assert!(!self.started);
        self.started = true;
        self.start_ts = start_ts;
        self
    }

    fn prewrite_execute(&self, dml: &mut Dml<'a>, row_cache: RowCache<'_>) -> Vec<Mutation> {
        match dml {
            Dml::Ins(inserter) => match inserter.prewrite(self.start_ts, row_cache) {
                TxnMutations::Muts { muts } => muts,
                TxnMutations::Chunks { .. } => unreachable!(),
            },
            Dml::Del(deleter) => deleter.prewrite(self.start_ts, row_cache),
            Dml::Empty => panic!("Dml can't be Empty"),
        }
    }

    pub fn prewrite(&mut self, mut dml: Dml<'a>, row_cache: RowCache<'_>) {
        assert!(self.started);
        assert!(!self.committed);
        let r = self.prewrite_execute(&mut dml, row_cache);
        self.prewrites.push((dml, r));
    }

    pub fn commit(&mut self) {
        assert!(self.started);
        assert!(!self.committed);

        if self.prewrites.is_empty() {
            return;
        }

        for (dml, mutations) in &mut self.prewrites {
            match dml {
                Dml::Ins(inserter) => {
                    let _ = inserter.commit(self.start_ts, mutations);
                }
                Dml::Del(deleter) => {
                    deleter.commit(self.start_ts, mutations);
                }
                Dml::Empty => panic!("Dml can't be Empty"),
            }
        }
        self.committed = true;
    }

    pub fn into_prewrites(self) -> Vec<(Dml<'a>, Vec<Mutation>)> {
        self.prewrites
    }
}

pub(crate) struct DagTestContext {
    temp_dir: TempDir,
    _oss: ObjectStorageService,
    pub(crate) rt: tokio::runtime::Runtime,
    dfs: Arc<dyn Dfs>,
}

impl DagTestContext {
    fn new() -> (Self, kvengine::dfs::DFSConfig) {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let (temp_dir, oss, dfs_cfg) = prepare_dfs("oss_");
        let dfs_conf = dfs_cfg.clone();
        let dfs = new_dfs_from_config(dfs_conf);
        (
            Self {
                temp_dir,
                _oss: oss,
                rt,
                dfs,
            },
            dfs_cfg,
        )
    }
}

const KEYSPACE_ID: u32 = 1;

const MEM_TABLE_SIZE: usize = 256;
const BLOCK_SIZE: usize = 256;
const IA_SEGMENT_SIZE: i64 = 1024;

pub(crate) struct DagTest<'a> {
    table: &'a ProductTable,
    cluster: ServerCluster,
    pub client: ClusterClient,
    pub ctx: DagTestContext,
    snap_ctx: SnapCtx,
    mem_limiter: MemoryLimiter,
    pub max_handle_duration: Duration,
}

impl<'a> DagTest<'a> {
    pub fn new(table: &'a ProductTable) -> Self {
        Self::with_options(table, TikvWorkerOptions::default(), |_| {})
    }

    fn with_options(
        table: &'a ProductTable,
        worker_options: TikvWorkerOptions,
        configure: impl Fn(&mut tikv::config::TikvConfig),
    ) -> Self {
        let node_id = alloc_node_id();

        let (ctx, dfs_cfg) = DagTestContext::new();
        let security_conf = SecurityConfig::default();

        let pd = PdWrapper::new_test(1, &security_conf, None);
        let mut cluster = ServerClusterBuilder::new(vec![node_id], |_, conf| {
            conf.dfs = dfs_cfg.clone();
            conf.security = security_conf.clone();
            conf.rocksdb.writecf.write_buffer_size = ReadableSize(MEM_TABLE_SIZE as u64);
            conf.rocksdb.writecf.block_size = ReadableSize(BLOCK_SIZE as u64);
            configure(conf);
        })
        .pd(pd)
        .build();
        cluster.start_tikv_workers(alloc_node_id_vec(1), worker_options);

        let mut client = cluster.new_client_opt(ClusterClientOptions {
            txn_file_max_chunk_size: Some(1024),
            ..Default::default()
        });
        client.split_keyspace(KEYSPACE_ID);
        let master_key = cluster.get_kvengine(node_id).get_master_key();
        let block_cache =
            BlockCache::new(BlockCacheType::Quick, 64 * BLOCK_SIZE as u64, BLOCK_SIZE);
        let txn_chunk_manager = TxnChunkManager::new(
            vec![],
            cluster.get_dfs().unwrap(),
            block_cache.clone(),
            None,
            with_pool_size(2),
            TxnChunkManagerConfig {
                gc_interval: ReadableDuration::secs(1),
                gc_ttl: ReadableDuration::secs(1),
            },
        );
        let snap_ctx = SnapCtx {
            dfs: cluster.get_dfs().unwrap(),
            master_key,
            block_cache,
            vector_index_cache: None,
            columnar_file_cache: None,
            fts_cache: FtsCache::disabled(),
            fts_delta_cache: FtsDeltaCache::disabled(),
            schema_files: None,
            txn_chunk_manager,
            ia_ctx: IaCtx::Disabled(cluster.get_kvengine(node_id).transition_limiter()),
            prepare_type: PrepareType::All,
            prepare_on_caller: false,
            read_columnar: true,
            meta_file_cache: new_meta_file_cache(1024 * 1024),
            columnar_meta_cache: ColumnarMetaCache::default(),
            encryption_key_manager: cluster.get_kvengine(node_id).get_encryption_key_manager(),
            strict_file_memory_quota: Arc::new(tikv_util::memory::MemoryQuota::new(usize::MAX)),
            strict_file_memory_quota_wait_timeout: std::time::Duration::from_secs(2),
        };
        let mem_limiter = MemoryLimiter::new(u64::MAX, None);

        Self {
            table,
            cluster,
            client,
            ctx,
            snap_ctx,
            mem_limiter,
            max_handle_duration: Duration::from_secs(1),
        }
    }

    pub fn get_ts(&self) -> txn_types::TimeStamp {
        self.client.get_ts()
    }

    pub fn get_inserter(&mut self) -> Dml<'_> {
        self.get_inserter_opt(false)
    }

    fn get_inserter_opt(&mut self, use_txn_file: bool) -> Dml<'_> {
        Dml::Ins(Insert::new(&mut self.client, use_txn_file))
    }

    #[allow(dead_code)]
    fn get_deleter(&mut self) -> Dml<'_> {
        Dml::Del(Delete::new(&mut self.client))
    }

    pub fn get_row_cache(&self) -> RowCache<'a> {
        RowCache::new(self.table)
    }

    pub fn get_txn_chunk_manager(&self) -> &TxnChunkManager {
        &self.snap_ctx.txn_chunk_manager
    }

    pub fn get_key_range_all(&self) -> coppb::KeyRange {
        let mut key_range = self.table.get_record_range_all();
        encode_key_range(&mut key_range);
        key_range
    }

    pub fn get_index_key_range_all(&self, index_id: i64) -> coppb::KeyRange {
        let mut key_range = self.table.get_index_range_all(index_id);
        encode_key_range(&mut key_range);
        key_range
    }

    pub fn get_key_range(&self, start: i64, end: i64) -> coppb::KeyRange {
        let mut key_range = self.table.get_record_range(start, end);
        encode_key_range(&mut key_range);
        key_range
    }

    pub fn _get_index_key_range(&self, index_id: i64, start: i64, end: i64) -> coppb::KeyRange {
        let mut key_range = self.table.get_index_record_range(index_id, start, end);
        encode_key_range(&mut key_range);
        key_range
    }

    #[allow(dead_code)]
    fn execute_select_range(
        &mut self,
        req: Request,
        index_id: Option<i64>,
        start: i64,
        end: i64,
    ) -> kvproto::coprocessor::Response {
        let select_key_range = if let Some(index_id) = index_id {
            self._get_index_key_range(index_id, start, end)
        } else {
            self.get_key_range(start, end)
        };
        let snapshot = self.fetch_snapshot(self.get_ts().into_inner(), vec![select_key_range]);
        match self.execute(snapshot, req) {
            Ok(resp) => resp,
            Err(e) => panic!("{}", e),
        }
    }

    pub fn insert_and_commit(&mut self, rows: &[(i64, Option<&str>, i64)]) {
        self.insert_and_commit_opt(rows, false);
    }

    pub fn insert_and_commit_opt(&mut self, rows: &[(i64, Option<&str>, i64)], use_txn_file: bool) {
        let mut row_cache = self.get_row_cache();
        row_cache.add_rows(rows);
        Txn::auto_commit(self.get_inserter_opt(use_txn_file), row_cache);
    }

    pub fn insert_rows(&mut self, count: i64) {
        let mut to_insert = count;
        let (batches, mut batch_size) = if to_insert < MAX_INSERT_BATCH_SIZE {
            (1, to_insert)
        } else {
            let mut batch_size = to_insert / MAX_INSERT_BATCH_SIZE;
            if to_insert % MAX_INSERT_BATCH_SIZE > 0 {
                batch_size += 1;
            }
            (batch_size, MAX_INSERT_BATCH_SIZE)
        };

        for i in 0..batches {
            let mut row_cache = self.get_row_cache();

            batch_size = if batch_size > to_insert {
                to_insert
            } else {
                batch_size
            };

            for j in 0..batch_size {
                let mut container = row_cache.container();

                row_cache
                    .add_col(
                        &mut container,
                        &self.table["id"],
                        Datum::I64(count - to_insert),
                    )
                    .add_col(
                        &mut container,
                        &self.table["name"],
                        Datum::Bytes(format!("j: {}", j).into()),
                    )
                    .add_col(&mut container, &self.table["count"], Datum::I64(i))
                    .push(container);

                to_insert -= 1;
            }

            Txn::auto_commit(self.get_inserter(), row_cache);
        }
        assert_eq!(to_insert, 0);
    }

    fn fetch_snapshot(
        &mut self,
        start_ts: u64,
        key_ranges: Vec<coppb::KeyRange>,
    ) -> DagTestSnapshot {
        match self
            .client
            .get_memtable_snapshot(None, start_ts, key_ranges)
        {
            Ok((memtable_rows, cs, ctx)) => DagTestSnapshot {
                memtable_rows,
                cs,
                ctx,
            },
            Err(e) => panic!("get_memtable_snapshot failed: {}", e),
        }
    }

    fn execute_select_all_generic(
        &mut self,
        req: Request,
        index_id: Option<i64>,
    ) -> kvproto::coprocessor::Response {
        let select_key_range = if let Some(index_id) = index_id {
            self.get_index_key_range_all(index_id)
        } else {
            self.get_key_range_all()
        };
        let snapshot = self.fetch_snapshot(self.get_ts().into_inner(), vec![select_key_range]);
        match self.execute(snapshot, req) {
            Ok(resp) => resp,
            Err(e) => panic!("{}", e),
        }
    }

    fn select_all(&mut self, mut req: Request, index_id: Option<i64>) -> tipb::SelectResponse {
        let ranges = req.mut_ranges();
        for key_range in ranges.iter_mut() {
            encode_key_range(key_range);
        }
        let cop_resp = self.execute_select_all_generic(req, index_id);
        let mut resp = tipb::SelectResponse::default();
        resp.merge_from_bytes(cop_resp.get_data()).unwrap();
        resp
    }

    // Reusable HTTP fixture: the supplied request and serialized snapshot run
    // through CloudWorker's actual limiter, snapshot and execution boundaries.
    fn execute_http(
        &self,
        snapshot: &DagTestSnapshot,
        mut req: Request,
        accept_protobuf: bool,
    ) -> (http::StatusCode, http::HeaderMap, bytes::Bytes) {
        req.set_context(snapshot.ctx.clone());
        // The legacy snapshot fixture returns only routing metadata. Real HTTP
        // remote requests also carry the request tenant explicitly.
        req.mut_context().set_keyspace_id(KEYSPACE_ID);
        req.mut_context().set_api_version(ApiVersion::V2);
        req.mut_context().set_max_execution_duration_ms(30_000);
        req.mut_context()
            .set_resource_group_tag(b"worker-fairness-test".to_vec());
        let body = tikv::coprocessor::remote_dispatcher::encode_remote_cop_request(
            &req.write_to_bytes().unwrap(),
            &snapshot.memtable_rows,
            &snapshot.cs,
        );
        self.ctx.rt.block_on(async {
            let mut builder = http::Request::post(format!(
                "http://{}/coprocessor",
                self.cluster.tikv_worker_endpoints()[0]
            ));
            if accept_protobuf {
                builder =
                    builder.header(http::header::ACCEPT, tikv_util::http::CONTENT_TYPE_PROTOBUF);
            }
            let response = hyper::Client::new()
                .request(builder.body(hyper::Body::from(body)).unwrap())
                .await
                .unwrap();
            let (parts, body) = response.into_parts();
            (
                parts.status,
                parts.headers,
                hyper::body::to_bytes(body).await.unwrap(),
            )
        })
    }

    pub fn execute(
        &self,
        snapshot: DagTestSnapshot,
        mut req: Request,
    ) -> Result<coppb::Response, CopError> {
        req.mut_context().set_api_version(ApiVersion::V2);
        let tag = cloud_worker::get_cop_req_tag(&req);
        let f = tikv_util::init_task_local(async {
            let tracker = GLOBAL_TRACKERS.insert(tracker::Tracker::new(RequestInfo::new(
                req.get_context(),
                RequestType::Unknown,
                req.start_ts,
            )));
            set_tls_tracker_token(tracker);
            let res =
                TrackedFuture::new(async move {
                    let (snap_access, mem_limiter_guard) = SnapAccess::construct_snapshot(
                        &tag,
                        &self.snap_ctx,
                        &snapshot.memtable_rows,
                        &snapshot.cs,
                        self.mem_limiter.clone(),
                    )
                    .await
                    .map_err(|e| CopError::Other(format!("Failed to construct snapshot: {}", e)))?;

                    let mut prefetched_segments = Vec::new();
                    if self.snap_ctx.ia_ctx.is_enabled() {
                        prefetched_segments = tikv::coprocessor::prefetch_ia_remote_segments(
                            &tag,
                            &self.snap_ctx,
                            &snap_access,
                            req.get_ranges(),
                            Deadline::from_now(Duration::from_secs(60)),
                        )
                        .await
                        .unwrap()
                        .1;
                    }

                    let snap = RegionSnapshot::from_snapshot(snap_access, None, None);

                    let res = tikv::coprocessor::parse_request_and_handle_remote_cop::<
                        RegionSnapshot,
                    >(
                        req, None, self.max_handle_duration, u64::MAX, snap
                    )
                    .await;
                    drop(prefetched_segments);
                    drop(mem_limiter_guard);
                    res.map(|mut result| result.response.consume())
                })
                .await;
            GLOBAL_TRACKERS.remove(tracker);
            res
        });
        self.ctx.rt.block_on(f)
    }

    pub fn get_snap_access(
        &mut self,
        start_ts: u64,
        key_ranges: Vec<coppb::KeyRange>,
    ) -> SnapAccess {
        let snapshot = self.fetch_snapshot(start_ts, key_ranges);
        let f = async {
            SnapAccess::construct_snapshot(
                "snapshot",
                &self.snap_ctx,
                &snapshot.memtable_rows,
                &snapshot.cs,
                self.mem_limiter.clone(),
            )
            .await
            .unwrap()
        };
        self.ctx.rt.block_on(f).0
    }

    pub fn setup_ia(&mut self, enable: bool) {
        let ia_ctx = if enable {
            let path = self.ctx.temp_dir.path();
            let cap = IaCapacity::MemoryAndDiskCap(
                (100 * IA_SEGMENT_SIZE as u64).into(),
                vec![path.join("seg")],
                (1000 * IA_SEGMENT_SIZE as u64).into(),
            );
            let opts = IaManagerOptionsBuilder::default()
                .capacity(cap)
                .segment_size(IA_SEGMENT_SIZE)
                .freq_update_interval(Duration::from_secs(1))
                .build()
                .unwrap();
            let ia_mgr = IaManager::new(
                opts,
                self.ctx.dfs.clone(),
                None,
                self.ctx.rt.handle().clone().into(),
            )
            .unwrap();
            let meta_path = path.join("meta");
            std::fs::create_dir_all(&meta_path).unwrap();
            IaCtx::Enabled(ia_mgr, Arc::new(vec![meta_path]))
        } else {
            IaCtx::Disabled(self.snap_ctx.ia_ctx.transition_limiter())
        };
        self.snap_ctx.ia_ctx = ia_ctx;
    }

    // Check IA logics have been reached.
    pub fn check_ia(&self) {
        if let IaCtx::Enabled(mgr, _) = &self.snap_ctx.ia_ctx {
            let compacted = wait_for_keyspace_stats(
                &self.ctx.rt,
                &self.cluster,
                &self.cluster.get_pd_client(),
                KEYSPACE_ID,
                Self::expect_compacted,
                true,
                Duration::from_millis(500),
            )
            .is_ok();

            if compacted {
                let segments = block_on(mgr.get_local_segments());
                info!("segments: {:?}", segments);
                assert!(!segments.is_empty());
            }
        }
    }

    pub fn check_ia_segments(&self) {
        if let IaCtx::Enabled(mgr, _) = &self.snap_ctx.ia_ctx {
            let segments = block_on(mgr.get_local_segments());
            assert!(
                !segments.is_empty(),
                "prefetch should populate IA segments: {:?}",
                segments
            );
        }
    }

    pub fn ia_remote_read_total_bytes_consumed(&self) -> usize {
        if let IaCtx::Enabled(mgr, _) = &self.snap_ctx.ia_ctx {
            mgr.remote_read_total_bytes_consumed()
        } else {
            0
        }
    }

    pub fn perform_major_compaction(&self) {
        let pd_client = self.cluster.get_pd_client();
        request_major_compaction(&self.ctx.rt, pd_client.as_ref(), KEYSPACE_ID);

        wait_for_keyspace_stats(
            &self.ctx.rt,
            &self.cluster,
            pd_client.as_ref(),
            KEYSPACE_ID,
            Self::expect_compacted,
            true,
            MAJOR_COMPACTION_DEFAULT_TIMEOUT,
        )
        .unwrap();
    }

    pub fn expect_compacted(stats: &ShardStats) -> bool {
        stats.compaction_score < 1.0 && stats.cfs[WRITE_CF].levels.iter().any(|l| l.num_tables > 0)
    }

    fn set_memory_limiter_cap(&mut self, cap: u64) {
        self.mem_limiter = MemoryLimiter::new(cap, None);
    }
}

impl Drop for DagTest<'_> {
    fn drop(&mut self) {
        self.cluster.stop();
    }
}

fn handle_select(
    dag_test: &mut DagTest<'_>,
    req: Request,
    index_id: Option<i64>,
) -> tipb::SelectResponse {
    dag_test.select_all(req, index_id)
}

fn init_with_data<'a>(
    tbl: &'a ProductTable,
    rows: &[(i64, Option<&str>, i64)],
    enable_ia: bool,
) -> DagTest<'a> {
    let mut dag_test = DagTest::new(tbl);
    dag_test.setup_ia(enable_ia);
    dag_test.insert_and_commit(rows);
    dag_test
}

fn add_txn_prefix(key: &[u8]) -> Vec<u8> {
    let mut v = api_version::ApiV2::get_txn_keyspace_prefix(1);
    v.extend_from_slice(key);
    v
}

fn encode_key_range(key_range: &mut coppb::KeyRange) {
    key_range.set_start(add_txn_prefix(key_range.get_start()));
    key_range.set_end(add_txn_prefix(key_range.get_end()));
}
