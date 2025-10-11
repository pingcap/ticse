// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use builtin_dfs::BuiltinDfs;
use bytes::Bytes;
use http::{Request, StatusCode};
use hyper::{client::HttpConnector, Body, Client};
use kvengine::dfs::{Dfs, FileType, Options};
use pd_client::PdClient;
use test_cloud_server::{alloc_node_id_vec, ServerCluster, ServerClusterBuilder};
use tikv::config::TikvConfig;
use tikv_util::info;
use tokio::runtime::Runtime;

/// Test context for BuiltinDfs integration tests.
struct BuiltinDfsTestContext {
    cluster: ServerCluster,
    builtin_dfs: BuiltinDfs,
    status_addr: String,
    http_client: Client<HttpConnector>,
    runtime: Runtime,
    opts: Options,
}

impl BuiltinDfsTestContext {
    /// Create a new test context with a cluster and BuiltinDfs client.
    fn new() -> Self {
        test_util::init_log_for_test();

        // Start a cluster with builtin DFS
        let nodes = alloc_node_id_vec(1);
        let cluster = ServerClusterBuilder::new(nodes.clone(), |_, conf: &mut TikvConfig| {
            conf.dfs.s3_endpoint = "local".to_string();
        })
        .pd_server_cnt(1)
        .build();

        cluster.wait_region_replicated(&[], 1);

        let node_id = nodes[0];
        let status_addr = cluster.status_addr(node_id);
        let http_client = Client::new();
        let runtime = Runtime::new().unwrap();

        // Create BuiltinDfs using the cluster's PD client
        let pd_client = cluster.get_pd_client();
        let builtin_dfs = BuiltinDfs::new(pd_client.clone());

        // Get actual region info
        let region = pd_client.get_region(b"").unwrap();
        let region_id = region.get_id();
        let region_ver = region.get_region_epoch().get_version();
        let opts = Options::default().with_shard(region_id, region_ver);

        Self {
            cluster,
            builtin_dfs,
            status_addr,
            http_client,
            runtime,
            opts,
        }
    }

    /// Create a file via BuiltinDfs and wait for it to be written.
    fn create_file(&self, file_id: u64, file_data: &[u8]) {
        info!("Creating file {} with {} bytes", file_id, file_data.len());
        self.runtime
            .block_on(
                self.builtin_dfs
                    .create(file_id, Bytes::from(file_data.to_vec()), self.opts),
            )
            .expect("Failed to create file via BuiltinDfs");

        // Wait a bit for file to be written
        std::thread::sleep(std::time::Duration::from_millis(100));
    }

    /// Send an HTTP GET request and return the response.
    fn http_get(&self, url: &str) -> hyper::Response<Body> {
        let req = Request::get(url).body(Body::empty()).unwrap();
        self.runtime
            .block_on(self.http_client.request(req))
            .unwrap()
    }

    /// Stop the cluster.
    fn stop(mut self) {
        self.cluster.stop();
    }
}

/// Test status_server size_only API via BuiltinDfs and HTTP.
///
/// This test validates that:
/// 1. BuiltinDfs can create files which status_server can query
/// 2. status_server returns correct file size via size_only parameter
/// 3. Size query returns 500 for non-existent files
#[test]
fn test_builtin_dfs_size() {
    let ctx = BuiltinDfsTestContext::new();

    // Test parameters
    let file_id = 54321u64;
    let file_type = FileType::Sst;
    let file_data = b"Hello, status_server size API test!";
    let expected_size = file_data.len() as u64;

    // HTTP endpoint for size query
    let size_url = format!(
        "http://{}/dfs/{}?file_type={}&size_only=true",
        ctx.status_addr,
        file_id,
        file_type.suffix()
    );

    info!("Testing size_only before file creation - should return 500");
    // Test 1: size query before file creation should return 500
    let resp = ctx.http_get(&size_url);
    assert_eq!(
        resp.status(),
        StatusCode::INTERNAL_SERVER_ERROR,
        "Should return 500 for non-existent file"
    );

    // Create the file
    ctx.create_file(file_id, file_data);

    info!("Testing size_only after file creation via HTTP");
    // Test 2: size query after file creation should return correct size
    let resp = ctx.http_get(&size_url);
    assert_eq!(
        resp.status(),
        StatusCode::OK,
        "Should return 200 for existing file"
    );

    // Parse size from response body
    let body_bytes = ctx
        .runtime
        .block_on(hyper::body::to_bytes(resp.into_body()))
        .unwrap();
    let size_str = String::from_utf8_lossy(&body_bytes);
    let size: u64 = size_str
        .trim()
        .parse()
        .expect("Failed to parse size from response");
    assert_eq!(
        size, expected_size,
        "File size should match: expected {}, got {}",
        expected_size, size
    );

    info!("Test completed successfully!");
    ctx.stop();
}

/// Test status_server check_exists_only API via BuiltinDfs and HTTP.
///
/// This test validates that:
/// 1. BuiltinDfs can create files which status_server can query
/// 2. status_server returns correct status via check_exists_only parameter
/// 3. Exists query returns 500 for non-existent files
/// 4. Exists query returns 200 for existing files
#[test]
fn test_builtin_dfs_exists() {
    let ctx = BuiltinDfsTestContext::new();

    // Test parameters
    let file_id = 12345u64;
    let file_type = FileType::Sst;
    let file_data = b"Hello, status_server exists API test!";

    // HTTP endpoint for exists query
    let exists_url = format!(
        "http://{}/dfs/{}?file_type={}&check_exists_only=true",
        ctx.status_addr,
        file_id,
        file_type.suffix()
    );

    info!("Testing check_exists_only before file creation - should return 500");
    // Test 1: exists query before file creation should return 500
    let resp = ctx.http_get(&exists_url);
    assert_eq!(
        resp.status(),
        StatusCode::INTERNAL_SERVER_ERROR,
        "Should return 500 for non-existent file"
    );

    // Create the file
    ctx.create_file(file_id, file_data);

    info!("Testing check_exists_only after file creation via HTTP");
    // Test 2: exists query after file creation should return 200
    let resp = ctx.http_get(&exists_url);
    assert_eq!(
        resp.status(),
        StatusCode::OK,
        "Should return 200 for existing file"
    );

    // Response body should be empty for exists check
    let body_bytes = ctx
        .runtime
        .block_on(hyper::body::to_bytes(resp.into_body()))
        .unwrap();
    assert!(
        body_bytes.is_empty(),
        "Response body should be empty for exists check"
    );

    info!("Testing BuiltinDfs::exists method directly");
    // Test 3: Test BuiltinDfs::exists method directly
    let exists = ctx
        .runtime
        .block_on(ctx.builtin_dfs.exists(file_id, ctx.opts))
        .expect("BuiltinDfs::exists should succeed");
    assert!(exists, "File should exist");

    info!("Test completed successfully!");
    ctx.stop();
}
