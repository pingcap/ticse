// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{
    fs,
    io::Write,
    net::TcpListener,
    path::{Path, PathBuf},
    process::Command,
    sync::atomic::Ordering,
    time::Duration,
};

use chrono::Utc;
use futures::executor::block_on;
use http::{Method, StatusCode};
use security::{HttpClient, SecurityConfig, SecurityManager};
use serde_derive::{Deserialize, Serialize};
use sqlx::ConnectOptions;
use test_cloud_server::{
    keyspace::KeyspaceManager,
    must_wait_result,
    oss::prepare_dfs,
    sync_diff_inspector::SyncDiffer,
    ticdc::{ChangefeedFilter, ChangefeedParams, ChangefeedReplicaConfig},
    tidb::{ConnParams, TidbCluster},
    tpc::Tpc,
};
use tikv_util::{
    info,
    sys::process::{ChildSupervisorHandle, ProcessSpawnSpec, StopReason, spawn_supervisor},
    time::Instant,
};

use crate::{
    Running, TPCC_COUNTER,
    test_tidb::{
        NODES_COUNT, Switches, TIDB_HEALTHY_TIMEOUT, WorkloadStats, check_and_stop_components,
        get_tidb_conn_params, prepare_cluster, prepare_tidb_cluster_with_keyspace_count,
        start_components_with_keyspace_count, stop_schedulers, verify_cluster,
    },
    test_tpc::check_tpc_binary,
    *,
};

const CDC_KEYSPACE_COUNT_ENV_KEY: &str = "CDC_KEYSPACE_COUNT";
const CDC_KEYSPACE_COUNT_DEFAULT: usize = 2;
const CDC_BIN_ENV_KEY: &str = "CDC_BIN";
const CDC_HEALTHY_TIMEOUT: Duration = Duration::from_secs(120);
const CHANGEFEED_WAIT_TIMEOUT: Duration = Duration::from_secs(180);
const WAIT_SYNC_TIMEOUT: Duration = Duration::from_secs(300);
const NO_PROGRESS_TIMEOUT: Duration = Duration::from_secs(180);
const SYNC_POINT_INTERVAL: Duration = Duration::from_secs(30);
const TPCC_WAREHOUSES: usize = 2;
const TPCC_MAX_PROCS: usize = 1;
const TPCC_THREADS: usize = 4;
const TPCC_RUN_DURATION: Duration = Duration::from_secs(10);
const TEST_DURATION: u64 = 120;

#[test]
fn test_random_cdc() {
    init_logger();
    let _cdc_dir_guard = tempfile::Builder::new().prefix("cdc_").tempdir().unwrap();
    let cdc_dir = _cdc_dir_guard.path().to_path_buf();
    tikv_util::set_panic_hook(false, cdc_dir.to_str().unwrap());

    let prepare_time = Instant::now_coarse();
    let keyspace_count = cdc_keyspace_count_from_env();
    let test_duration = Duration::from_secs(env_param("TEST_DURATION", TEST_DURATION));
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .worker_threads(4)
        .thread_name("test_random_cdc")
        .build()
        .unwrap();
    let _guard = runtime.enter();

    let switches = normalized_cdc_switches();
    info!("cdc switches"; "switches" => ?switches, "keyspace_count" => keyspace_count);

    let cdc_bin = std::env::var(CDC_BIN_ENV_KEY).expect("env CDC_BIN is not set");
    validate_cdc_binary(&cdc_bin);
    let tpc_bin = std::env::var(crate::test_tidb::TPC_BIN_ENV_KEY).expect("env TPC_BIN is not set");
    check_tpc_binary(&tpc_bin);

    let (_temp_dir, _oss, dfs_config) = prepare_dfs("oss_");
    let security_conf = new_security_config();
    let tc = prepare_tidb_cluster_with_keyspace_count(&security_conf, &switches, keyspace_count);
    let mut cluster = prepare_cluster(
        &dfs_config,
        &security_conf,
        NODES_COUNT,
        keyspace_count,
        &switches,
        &tc,
    );
    let pd_client = cluster.get_pd_client_ext();
    let pd_ctl = std::sync::Arc::new(cluster.get_pd_control().unwrap());
    let keyspace_manager = cluster.keyspace_manager().clone();

    let tikv_worker_addr = cluster.tikv_worker_endpoints().pop().unwrap();
    start_components_with_keyspace_count(
        &tc,
        tikv_worker_addr,
        &switches,
        &dfs_config,
        &runtime,
        keyspace_count,
    );

    let downstream =
        DownstreamTidb::start(cdc_dir.join("downstream"), switches.rep_log_level.clone());
    runtime.block_on(downstream.wait_healthy());
    runtime.block_on(downstream.init_gc_safe_point());

    let cdc = CdcServer::start(
        cdc_dir.join("cdc"),
        cdc_bin,
        tc.pd.endpoints(),
        switches.rep_log_level.clone(),
    );
    let http_client = SecurityManager::new(&SecurityConfig::default())
        .unwrap()
        .http_client(hyper::Client::builder())
        .unwrap();
    runtime.block_on(cdc.wait_healthy(&http_client));

    let cases = build_keyspace_cases(&tc, &keyspace_manager, &cdc_dir, SYNC_POINT_INTERVAL);
    assert_eq!(
        cases.len(),
        keyspace_count,
        "CDC test expected {keyspace_count} keyspaces, got {:?}",
        cases.iter().map(|c| c.keyspace_id).collect::<Vec<_>>()
    );
    validate_keyspace_query_contract(&http_client, cdc.addr(), &cases[0]);

    let client = cluster.new_client();
    let downstream_conn = downstream.conn_params();
    let mut sync_differs = Vec::with_capacity(cases.len());
    for case in &cases {
        let start_ts = client.get_ts().into_inner();
        create_changefeed(&http_client, cdc.addr(), case, &downstream_conn, start_ts);
        wait_changefeed_normal(&http_client, cdc.addr(), case);
        runtime.block_on(prepare_tpcc_for_keyspace(&keyspace_manager, &tpc_bin, case));
        sync_differs.push(SyncDiffer::new(
            case.sync_diff_dir.clone(),
            case.upstream_conn.clone(),
            downstream_conn.clone(),
            case.filter_rules.clone(),
            case.sync_point_interval,
            switches.rep_log_level.clone(),
        ));
    }

    info!("start CDC TPCC workloads"; "keyspace_count" => cases.len());
    let start_time = Instant::now();
    let running = Running::new_start();
    let handles = cases
        .iter()
        .cloned()
        .map(|case| {
            spawn_tpcc_for_keyspace(
                keyspace_manager.clone(),
                tpc_bin.clone(),
                case,
                running.clone(),
            )
        })
        .collect::<Vec<_>>();

    while start_time.saturating_elapsed() < test_duration {
        std::thread::sleep(Duration::from_secs(1));
    }

    info!("stop CDC TPCC workloads");
    running.stop();
    runtime.block_on(async {
        for handle in handles {
            handle.await.unwrap();
        }
    });
    for case in &cases {
        runtime.block_on(check_tpcc_for_keyspace(&keyspace_manager, &tpc_bin, case));
    }

    let verify_ts = client.get_ts().into_inner();
    for case in &cases {
        wait_changefeed_checkpoint(&http_client, cdc.addr(), case, verify_ts);
    }
    for (case, sync_differ) in cases.iter().zip(sync_differs.iter()) {
        info!("wait sync-diff final consistency"; "keyspace_id" => case.keyspace_id, "verify_ts" => verify_ts);
        sync_differ.must_wait_sync_to(
            verify_ts,
            WAIT_SYNC_TIMEOUT,
            NO_PROGRESS_TIMEOUT,
            case.sync_point_interval,
        );
    }

    runtime.block_on(async {
        for sync_differ in &sync_differs {
            sync_differ.stop().await;
        }
    });
    for case in &cases {
        delete_changefeed(&http_client, cdc.addr(), case);
        wait_changefeed_removed(&http_client, cdc.addr(), case);
    }

    cdc.stop();
    downstream.stop();
    runtime.block_on(async {
        check_and_stop_components(&tc).await;
        stop_schedulers(pd_ctl).await;
        verify_cluster(&mut cluster, &switches, &[]).await;
    });
    cluster.stop();
    let region_number = pd_client.get_regions_number();
    tc.pd.stop_all();

    let stats = WorkloadStats::collect();
    let stdout = std::io::stdout();
    writeln!(
        stdout.lock(),
        "{} TEST SUCCEED: elapsed {:?},{:?}, keyspace_count {}, region_number {}, {:?}",
        test_id(),
        prepare_time.saturating_elapsed(),
        start_time.saturating_elapsed(),
        keyspace_count,
        region_number,
        stats,
    )
    .unwrap();
    stdout.lock().flush().unwrap();
}

#[derive(Clone)]
struct CdcKeyspaceCase {
    keyspace_id: u32,
    keyspace_name: String,
    upstream_conn: ConnParams,
    tpcc_database: String,
    changefeed_id: String,
    filter_rules: Vec<String>,
    sync_diff_dir: PathBuf,
    sync_point_interval: Duration,
}

fn build_keyspace_cases(
    tc: &TidbCluster,
    keyspace_manager: &KeyspaceManager,
    cdc_dir: &Path,
    sync_point_interval: Duration,
) -> Vec<CdcKeyspaceCase> {
    let mut keyspace_ids = keyspace_manager.get_all_keyspaces();
    keyspace_ids.sort_unstable();
    keyspace_ids
        .into_iter()
        .map(|keyspace_id| {
            let keyspace_name = keyspace_manager
                .get_keyspace_meta(keyspace_id)
                .unwrap()
                .name();
            let tpcc_database = format!("tpcc_ks{keyspace_id}");
            let changefeed_id = changefeed_id_for_keyspace(keyspace_id);
            let filter_rules = vec![format!("`{tpcc_database}`.*")];
            CdcKeyspaceCase {
                keyspace_id,
                keyspace_name,
                upstream_conn: get_tidb_conn_params(tc, keyspace_manager, keyspace_id),
                tpcc_database,
                changefeed_id,
                filter_rules,
                sync_diff_dir: cdc_dir.join("sync_diff").join(format!("ks{keyspace_id}")),
                sync_point_interval,
            }
        })
        .collect()
}

fn normalized_cdc_switches() -> Switches {
    let mut switches = Switches::from_env();
    switches.rep_cdc_newarch = true;
    switches.tiflash_switch_on = false;
    switches.columnar_switch_on = false;
    switches.jepsen_switch_on = false;
    switches.unique_workload_switch_on = false;
    switches.remote_cop_min_block_size = 0;
    switches.ia_table_ratio = 0.0;
    switches.tidb_gc_lifetime = "600s".to_string();
    switches
}

fn cdc_keyspace_count_from_env() -> usize {
    parse_cdc_keyspace_count(std::env::var(CDC_KEYSPACE_COUNT_ENV_KEY).ok().as_deref())
}

fn parse_cdc_keyspace_count(value: Option<&str>) -> usize {
    let count = value
        .map(|s| {
            s.parse::<usize>()
                .expect("CDC_KEYSPACE_COUNT must be an integer")
        })
        .unwrap_or(CDC_KEYSPACE_COUNT_DEFAULT);
    assert!(count >= 1, "CDC_KEYSPACE_COUNT must be at least 1");
    assert!(
        count <= u16::MAX as usize,
        "CDC_KEYSPACE_COUNT must not exceed {}",
        u16::MAX
    );
    count
}

fn changefeed_id_for_keyspace(keyspace_id: u32) -> String {
    let id = test_id();
    if id.is_empty() {
        format!("random-cdc-ks{keyspace_id}")
    } else {
        format!("random-cdc-{id}-ks{keyspace_id}")
    }
}

fn validate_cdc_binary(cdc_bin: &str) {
    let meta =
        fs::metadata(cdc_bin).unwrap_or_else(|e| panic!("CDC_BIN {} is invalid: {}", cdc_bin, e));
    assert!(meta.is_file(), "CDC_BIN {} is not a file", cdc_bin);

    let output = Command::new(cdc_bin)
        .arg("server")
        .arg("--help")
        .output()
        .unwrap_or_else(|e| panic!("failed to execute {} server --help: {}", cdc_bin, e));
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "cdc binary help failed: status {:?}, stdout {}, stderr {}",
        output.status,
        stdout,
        stderr
    );
    let help = format!("{stdout}\n{stderr}");
    for flag in ["--pd", "--addr", "--data-dir", "--newarch"] {
        assert!(
            help.contains(flag),
            "cdc binary does not advertise required flag {}: {}",
            flag,
            help
        );
    }
}

struct CdcServer {
    addr: String,
    handle: ChildSupervisorHandle,
}

impl CdcServer {
    fn start(
        data_dir: PathBuf,
        cdc_bin: String,
        pd_endpoints: Vec<String>,
        log_level: String,
    ) -> Self {
        fs::create_dir_all(&data_dir).unwrap();
        let port = unused_local_port();
        let addr = format!("127.0.0.1:{port}");
        let log_file = data_dir.join("cdc.log");
        let spec = ProcessSpawnSpec::new(
            "random cdc",
            "cdc",
            "random-cdc-proc",
            cdc_bin,
            vec![
                "server".to_string(),
                format!("--addr={addr}"),
                format!("--log-file={}", log_file.display()),
                format!("--log-level={log_level}"),
                format!("--data-dir={}", data_dir.join("data").display()),
                format!("--pd={}", pd_endpoints.join(",")),
                "--newarch".to_string(),
            ],
            log_file,
        );
        let handle = spawn_supervisor(spec).unwrap_or_else(|e| panic!("start CDC failed: {}", e));
        Self { addr, handle }
    }

    fn addr(&self) -> &str {
        &self.addr
    }

    async fn wait_healthy(&self, client: &HttpClient) {
        let url = format!("http://{}/api/v2/status", self.addr);
        must_wait_result(
            || block_on(dispatch_http(client, Method::GET, &url, None)).map(|_| ()),
            CDC_HEALTHY_TIMEOUT.as_secs() as usize,
            || format!("wait TiCDC healthy at {url}"),
        );
    }

    fn stop(self) {
        self.handle
            .stop_and_join(StopReason::Destroy)
            .unwrap_or_else(|e| panic!("stop CDC failed: {}", e));
    }
}

#[derive(Default, Serialize)]
#[serde(rename_all = "kebab-case")]
struct LocalTidbConfig {
    split_table: bool,
    security: LocalTidbSecurityConfig,
}

#[derive(Default, Serialize)]
#[serde(rename_all = "kebab-case")]
struct LocalTidbSecurityConfig {
    enable_sem: bool,
}

struct DownstreamTidb {
    port: u16,
    status_port: u16,
    handle: ChildSupervisorHandle,
}

impl DownstreamTidb {
    fn start(data_dir: PathBuf, log_level: String) -> Self {
        fs::create_dir_all(&data_dir).unwrap();
        let port = unused_local_port();
        let status_port = unused_local_port();
        let tidb_bin =
            std::env::var(crate::test_tidb::TIDB_BIN_ENV_KEY).expect("env TIDB_BIN is not set");
        let config_file = data_dir.join("downstream-tidb.toml");
        fs::write(
            &config_file,
            toml::to_string(&LocalTidbConfig::default()).unwrap(),
        )
        .unwrap();
        let log_file = data_dir.join("downstream-tidb.log");
        let slow_log_file = data_dir.join("downstream-tidb-slow.log");
        let spec = ProcessSpawnSpec::new(
            "random cdc",
            "downstream-tidb",
            "random-cdc-downstream-tidb",
            tidb_bin,
            vec![
                "--store=unistore".to_string(),
                format!("--path={}", data_dir.join("data").display()),
                format!("--P={port}"),
                format!("--status={status_port}"),
                format!("--log-file={}", log_file.display()),
                format!("--log-slow-query={}", slow_log_file.display()),
                format!("--log-level={log_level}"),
                format!("--config={}", config_file.display()),
            ],
            log_file,
        );
        let handle = spawn_supervisor(spec)
            .unwrap_or_else(|e| panic!("start downstream TiDB failed: {}", e));
        Self {
            port,
            status_port,
            handle,
        }
    }

    fn conn_params(&self) -> ConnParams {
        ConnParams {
            host: "127.0.0.1".into(),
            port: self.port,
            user: "root".into(),
            password: "".into(),
        }
    }

    async fn wait_healthy(&self) {
        let client = hyper::Client::new();
        let url = format!("http://127.0.0.1:{}/health", self.status_port);
        test_cloud_server::try_wait_result_async(
            || {
                let client = client.clone();
                let url = url.clone();
                Box::pin(async move {
                    let req = http::Request::get(&url).body(hyper::Body::empty()).unwrap();
                    let resp = client.request(req).await.map_err(|e| e.to_string())?;
                    if resp.status().is_success() {
                        Ok(())
                    } else {
                        Err(format!("downstream TiDB unhealthy: {}", resp.status()))
                    }
                })
            },
            TIDB_HEALTHY_TIMEOUT.as_secs() as usize,
        )
        .await
        .unwrap_or_else(|e| panic!("wait downstream TiDB healthy failed: {}", e));
    }

    async fn init_gc_safe_point(&self) {
        let mut opts = sqlx::mysql::MySqlConnectOptions::new()
            .host("127.0.0.1")
            .port(self.port)
            .username("root")
            .database("test");
        opts.log_statements(log::LevelFilter::Info);
        let pool = sqlx::mysql::MySqlPoolOptions::new()
            .max_connections(4)
            .connect_with(opts)
            .await
            .unwrap();
        let sql = format!(
            "REPLACE INTO mysql.tidb values ('tikv_gc_safe_point', '{} +0000', '')",
            Utc::now().format("%Y%m%d-%H:%M:%S")
        );
        sqlx::query(&sql).execute(&pool).await.unwrap();
    }

    fn stop(self) {
        self.handle
            .stop_and_join(StopReason::Destroy)
            .unwrap_or_else(|e| panic!("stop downstream TiDB failed: {}", e));
    }
}

async fn prepare_tpcc_for_keyspace(
    keyspace_manager: &KeyspaceManager,
    tpc_bin: &str,
    case: &CdcKeyspaceCase,
) {
    let lock = keyspace_manager.get_keyspace_lock(case.keyspace_id);
    let _guard = lock.shared_lock().await;
    let pool = connect_upstream_pool(case).await;
    let sql = format!("CREATE DATABASE IF NOT EXISTS `{}`", case.tpcc_database);
    sqlx::query(&sql).execute(&pool).await.unwrap();

    let tpc = new_tpcc(case, tpc_bin);
    tpc.prepare(TPCC_THREADS).await.unwrap();
    tpc.check().await.unwrap();
}

async fn check_tpcc_for_keyspace(
    keyspace_manager: &KeyspaceManager,
    tpc_bin: &str,
    case: &CdcKeyspaceCase,
) {
    let lock = keyspace_manager.get_keyspace_lock(case.keyspace_id);
    let _guard = lock.shared_lock().await;
    new_tpcc(case, tpc_bin).check().await.unwrap();
}

fn spawn_tpcc_for_keyspace(
    keyspace_manager: KeyspaceManager,
    tpc_bin: String,
    case: CdcKeyspaceCase,
    running: Running,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let start_time = Instant::now_coarse();
        while running.get() {
            let lock = keyspace_manager.get_keyspace_lock(case.keyspace_id);
            let Some(_guard) = lock.try_shared_lock() else {
                tokio::task::yield_now().await;
                continue;
            };
            let tpc = new_tpcc(&case, &tpc_bin);
            let txns = tpc
                .run(TPCC_THREADS, false, true, TPCC_RUN_DURATION)
                .await
                .unwrap();
            TPCC_COUNTER.fetch_add(txns, Ordering::Relaxed);
            tpc.check().await.unwrap();
        }
        info!("cdc tpcc workload exit"; "keyspace_id" => case.keyspace_id, "dur" => ?start_time.saturating_elapsed());
    })
}

async fn connect_upstream_pool(case: &CdcKeyspaceCase) -> sqlx::MySqlPool {
    let mut opts = sqlx::mysql::MySqlConnectOptions::new()
        .host(&case.upstream_conn.host)
        .port(case.upstream_conn.port)
        .username(&case.upstream_conn.user)
        .database("test");
    if !case.upstream_conn.password.is_empty() {
        opts = opts.password(&case.upstream_conn.password);
    }
    opts.log_statements(log::LevelFilter::Info);
    sqlx::mysql::MySqlPoolOptions::new()
        .max_connections(8)
        .connect_with(opts)
        .await
        .unwrap()
}

fn new_tpcc(case: &CdcKeyspaceCase, tpc_bin: &str) -> Tpc {
    let mut tpc = Tpc::new(
        format!("cdc-tpcc-{}[{}]", case.keyspace_id, case.keyspace_name),
        PathBuf::from(tpc_bin),
    );
    tpc.tpcc()
        .host(&case.upstream_conn.host)
        .port(case.upstream_conn.port)
        .user(&case.upstream_conn.user)
        .password(&case.upstream_conn.password)
        .db(&case.tpcc_database)
        .warehouses(TPCC_WAREHOUSES)
        .max_procs(TPCC_MAX_PROCS);
    tpc
}

#[derive(Debug)]
struct HttpResponseText {
    status: StatusCode,
    body: String,
}

async fn dispatch_http(
    client: &HttpClient,
    method: Method,
    url: &str,
    body: Option<String>,
) -> std::result::Result<String, String> {
    let req = http::Request::builder()
        .method(method.as_str())
        .uri(url)
        .body(body.unwrap_or_default().into())
        .unwrap();
    let resp = client
        .request(req)
        .await
        .map_err(|e| format!("{method} {url}: failed to send request: {e}"))?;
    let status = resp.status();
    let body = hyper::body::to_bytes(resp.into_body())
        .await
        .map_err(|e| format!("{method} {url}: failed to read response body: {e}"))?;
    let body = String::from_utf8(body.to_vec())
        .map_err(|e| format!("{method} {url}: invalid utf-8 response: {e}"))?;
    if status.is_success() {
        Ok(body)
    } else {
        Err(format!(
            "{method} {url}: status {status}, body {}",
            redact_mysql_uri_userinfo(&body)
        ))
    }
}

async fn dispatch_http_allow_not_found(
    client: &HttpClient,
    method: Method,
    url: &str,
) -> std::result::Result<HttpResponseText, String> {
    let req = http::Request::builder()
        .method(method.as_str())
        .uri(url)
        .body("".into())
        .unwrap();
    let resp = client
        .request(req)
        .await
        .map_err(|e| format!("{method} {url}: failed to send request: {e}"))?;
    let status = resp.status();
    let body = hyper::body::to_bytes(resp.into_body())
        .await
        .map_err(|e| format!("{method} {url}: failed to read response body: {e}"))?;
    let body = String::from_utf8(body.to_vec())
        .map_err(|e| format!("{method} {url}: invalid utf-8 response: {e}"))?;
    Ok(HttpResponseText { status, body })
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct ChangefeedListResp {
    total: usize,
    items: Vec<ChangefeedInfo>,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct ChangefeedInfo {
    id: String,
    state: String,
    checkpoint_tso: u64,
    error: Option<serde_json::Value>,
}

fn validate_keyspace_query_contract(client: &HttpClient, cdc_addr: &str, case: &CdcKeyspaceCase) {
    let url = changefeed_list_url(cdc_addr, case);
    let body = block_on(dispatch_http(client, Method::GET, &url, None))
        .unwrap_or_else(|e| panic!("standalone TiCDC keyspace query validation failed: {}", e));
    let list = serde_json::from_str::<ChangefeedListResp>(&body).unwrap_or_else(|e| {
        panic!(
            "invalid TiCDC list response from {}: {}, body {}",
            url,
            e,
            redact_mysql_uri_userinfo(&body)
        )
    });
    assert_eq!(
        list.total,
        list.items.len(),
        "invalid TiCDC list total from {url}: {body}"
    );
}

fn create_changefeed(
    client: &HttpClient,
    cdc_addr: &str,
    case: &CdcKeyspaceCase,
    downstream: &ConnParams,
    start_ts: u64,
) {
    let url = changefeed_list_url(cdc_addr, case);
    let params = ChangefeedParams {
        changefeed_id: case.changefeed_id.clone(),
        sink_uri: format!(
            "mysql://{}@{}:{}",
            downstream.user, downstream.host, downstream.port
        ),
        start_ts: Some(start_ts),
        replica_config: ChangefeedReplicaConfig {
            enable_sync_point: true,
            sync_point_interval: format!("{}s", case.sync_point_interval.as_secs()),
            ignore_ineligible_table: Some(true),
            filter: Some(ChangefeedFilter {
                rules: case.filter_rules.clone(),
            }),
        },
    };
    let body = serde_json::to_string(&params).unwrap();
    must_wait_result(
        || {
            let body = body.clone();
            block_on(async {
                dispatch_http(client, Method::POST, &url, Some(body.clone()))
                    .await
                    .inspect_err(|e| {
                        assert!(
                            is_retryable_create_changefeed_error(e),
                            "create changefeed failed: url {url}, keyspace_id {}, keyspace_name {}, body {}, error {}",
                            case.keyspace_id,
                            case.keyspace_name,
                            redact_mysql_uri_userinfo(&body),
                            redact_mysql_uri_userinfo(e),
                        );
                    })
            })
        },
        CHANGEFEED_WAIT_TIMEOUT.as_secs() as usize,
        || format!("create changefeed {}", case.changefeed_id),
    );
}

fn is_retryable_create_changefeed_error(err: &str) -> bool {
    let retryable = [
        "CDC:ErrServerIsNotReady",
        "coordinator is not fully initialized",
        "server is not ready",
        "not ready",
    ];
    assert!(
        !err.contains("CDC:ErrChangeFeedAlreadyExists"),
        "changefeed id collision is not retryable: {}",
        err
    );
    retryable.iter().any(|s| err.contains(s))
}

fn wait_changefeed_normal(client: &HttpClient, cdc_addr: &str, case: &CdcKeyspaceCase) {
    must_wait_result(
        || {
            block_on(async {
                let info = query_changefeed(client, cdc_addr, case).await?;
                if info.state == "normal" {
                    Ok(())
                } else {
                    Err(format!(
                        "changefeed {} is not normal: state {}, checkpoint {}, error {:?}",
                        case.changefeed_id, info.state, info.checkpoint_tso, info.error
                    ))
                }
            })
        },
        CHANGEFEED_WAIT_TIMEOUT.as_secs() as usize,
        || format!("wait changefeed {} normal", case.changefeed_id),
    );
}

fn wait_changefeed_checkpoint(
    client: &HttpClient,
    cdc_addr: &str,
    case: &CdcKeyspaceCase,
    verify_ts: u64,
) {
    must_wait_result(
        || {
            block_on(async {
                let info = query_changefeed(client, cdc_addr, case).await?;
                if info.state == "normal" && info.checkpoint_tso >= verify_ts {
                    Ok(())
                } else {
                    Err(format!(
                        "changefeed {} checkpoint not reached: state {}, checkpoint {}, verify_ts {}, error {:?}",
                        case.changefeed_id, info.state, info.checkpoint_tso, verify_ts, info.error
                    ))
                }
            })
        },
        WAIT_SYNC_TIMEOUT.as_secs() as usize,
        || format!("wait changefeed {} checkpoint", case.changefeed_id),
    );
}

fn delete_changefeed(client: &HttpClient, cdc_addr: &str, case: &CdcKeyspaceCase) {
    let url = changefeed_query_url(cdc_addr, case);
    block_on(dispatch_http(client, Method::DELETE, &url, None))
        .unwrap_or_else(|e| panic!("delete changefeed failed: {}", e));
}

fn wait_changefeed_removed(client: &HttpClient, cdc_addr: &str, case: &CdcKeyspaceCase) {
    must_wait_result(
        || {
            block_on(async {
                let url = changefeed_query_url(cdc_addr, case);
                let resp = dispatch_http_allow_not_found(client, Method::GET, &url).await?;
                if resp.status == StatusCode::NOT_FOUND || !resp.body.contains(&case.changefeed_id)
                {
                    Ok(())
                } else {
                    Err(format!(
                        "changefeed {} still exists: status {}, body {}",
                        case.changefeed_id, resp.status, resp.body
                    ))
                }
            })
        },
        CHANGEFEED_WAIT_TIMEOUT.as_secs() as usize,
        || format!("wait changefeed {} removed", case.changefeed_id),
    );
}

async fn query_changefeed(
    client: &HttpClient,
    cdc_addr: &str,
    case: &CdcKeyspaceCase,
) -> std::result::Result<ChangefeedInfo, String> {
    let url = changefeed_query_url(cdc_addr, case);
    let body = dispatch_http(client, Method::GET, &url, None).await?;
    serde_json::from_str::<ChangefeedInfo>(&body).map_err(|e| {
        format!(
            "parse changefeed response failed: url {url}, body {}, err {e}",
            redact_mysql_uri_userinfo(&body)
        )
    })
}

fn changefeed_list_url(cdc_addr: &str, case: &CdcKeyspaceCase) -> String {
    format!(
        "http://{cdc_addr}/api/v2/changefeeds?keyspace={}",
        percent_encode_url_component(&case.keyspace_name)
    )
}

fn changefeed_query_url(cdc_addr: &str, case: &CdcKeyspaceCase) -> String {
    format!(
        "http://{cdc_addr}/api/v2/changefeeds/{}?keyspace={}",
        percent_encode_url_component(&case.changefeed_id),
        percent_encode_url_component(&case.keyspace_name)
    )
}

fn unused_local_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn percent_encode_url_component(value: &str) -> String {
    let mut encoded = String::with_capacity(value.len());
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                encoded.push(byte as char);
            }
            _ => encoded.push_str(&format!("%{byte:02X}")),
        }
    }
    encoded
}

fn redact_mysql_uri_userinfo(value: &str) -> String {
    let mut redacted = String::with_capacity(value.len());
    let mut remaining = value;
    while let Some(start) = remaining.find("mysql://") {
        let (prefix, after_prefix) = remaining.split_at(start + "mysql://".len());
        redacted.push_str(prefix);
        if let Some(at_pos) = after_prefix.find('@') {
            let userinfo = &after_prefix[..at_pos];
            if !userinfo.contains('/') && !userinfo.contains('?') && !userinfo.contains('#') {
                redacted.push_str("***@");
                remaining = &after_prefix[at_pos + 1..];
                continue;
            }
        }
        remaining = after_prefix;
    }
    redacted.push_str(remaining);
    redacted
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_cdc_keyspace_count_default() {
        assert_eq!(parse_cdc_keyspace_count(None), CDC_KEYSPACE_COUNT_DEFAULT);
    }

    #[test]
    fn test_parse_cdc_keyspace_count_valid() {
        assert_eq!(parse_cdc_keyspace_count(Some("3")), 3);
    }

    #[test]
    #[should_panic(expected = "CDC_KEYSPACE_COUNT must be at least 1")]
    fn test_parse_cdc_keyspace_count_rejects_zero() {
        parse_cdc_keyspace_count(Some("0"));
    }

    #[test]
    #[should_panic(expected = "CDC_KEYSPACE_COUNT must not exceed")]
    fn test_parse_cdc_keyspace_count_rejects_too_large() {
        parse_cdc_keyspace_count(Some("65536"));
    }

    #[test]
    fn test_percent_encode_url_component() {
        assert_eq!(percent_encode_url_component("ks1"), "ks1");
        assert_eq!(percent_encode_url_component("ks 1/a"), "ks%201%2Fa");
    }

    #[test]
    fn test_redact_mysql_uri_userinfo() {
        assert_eq!(
            redact_mysql_uri_userinfo("sink mysql://root:secret@127.0.0.1:4000/test"),
            "sink mysql://***@127.0.0.1:4000/test"
        );
        assert_eq!(
            redact_mysql_uri_userinfo("mysql://127.0.0.1:4000/test"),
            "mysql://127.0.0.1:4000/test"
        );
    }
}
