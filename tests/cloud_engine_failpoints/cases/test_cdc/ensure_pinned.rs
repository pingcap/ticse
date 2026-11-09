// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::{str::FromStr, sync::Arc, thread::sleep, time::Duration};

use api_version::ApiV2;
use cloud_worker::CloudWorker;
use grpcio::{ChannelBuilder, EnvBuilder, Environment};
use http::Uri;
use hyper::{Body, Method, Request};
use kvproto::{
    kvrpcpb::{Context, GetRequest, ScanLockRequest, ScanRequest},
    tikvpb::TikvClient,
};
use native_br::{backup, backup_worker};
use pd_client::Config as PdConfig;
use replication_worker::REP_SHARD_LOAD_TOTAL;
use test_cloud_server::{
    ServerClusterBuilder, alloc_node_id_vec, keyspace::make_row_key, must_wait_result,
    oss::prepare_dfs, ticdc::KeyspaceTestService, try_wait,
};
use test_util::alloc_port;
use tikv::config::TikvConfig;
use tikv_util::{
    codec::{bytes::encode_bytes, number::NumberEncoder},
    config::ReadableDuration,
};

use crate::cases::FailpointGuard;

const KEYSPACE_ID: u32 = 1;
const TABLE_ID: i64 = 42;

const TIDB_SCHEMA_VERSION_KEY: &[u8] = b"SchemaVersionKey";
const TIDB_META_KEY_PREFIX: u8 = b'm';
const STRING_DATA_TYPE: u8 = b's';

fn schema_version_key(keyspace_id: u32) -> Vec<u8> {
    let mut key = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
    let encoded_key = encode_bytes(TIDB_SCHEMA_VERSION_KEY);
    key.reserve(encoded_key.len() + 1 + 8);
    key.push(TIDB_META_KEY_PREFIX);
    key.extend_from_slice(&encoded_key);
    key.encode_u64(STRING_DATA_TYPE as u64).unwrap();
    key
}

#[test]
fn test_replication_worker_ensure_pinned_shards_event_driven() {
    let (_tmp_dir, mut oss, dfs_config) = prepare_dfs("test_replication_worker_ensure_pinned_");
    let nodes = alloc_node_id_vec(3);
    let mut cluster = ServerClusterBuilder::new(nodes, |_, conf: &mut TikvConfig| {
        conf.dfs = dfs_config.clone();
        conf.rfengine.lightweight_backup = true;
    })
    .pd_server_cnt(1)
    .build();
    cluster.wait_region_replicated(&[], 3);

    let pd_client = cluster.get_pure_pd_client();
    let mut client = cluster.new_client();
    client.split_keyspace(KEYSPACE_ID);

    // Split the keyspace at the end of the TiDB meta prefix so meta keys (`m...`)
    // and table keys (`t...`) land in different regions. This allows us to verify
    // that non-meta reads do not auto-load non-pinned shards.
    let mut meta_end_key_full = ApiV2::get_keyspace_prefix_by_id(KEYSPACE_ID);
    meta_end_key_full.push(TIDB_META_KEY_PREFIX + 1); // 'n'
    client.split(&meta_end_key_full);
    cluster.wait_region_replicated(&meta_end_key_full, 3);

    let meta_key_full = schema_version_key(KEYSPACE_ID);
    let meta_value = b"123".to_vec();
    let table_key_full = make_row_key(KEYSPACE_ID, TABLE_ID, b"k0001");
    let table_value = b"v0001".to_vec();

    client.put_kv(0..1, |_| meta_key_full.clone(), |_| meta_value.clone());
    client.put_kv(0..1, |_| table_key_full.clone(), |_| table_value.clone());
    client.verify_data_with_ref_store();
    let committed_read_ts = client.get_ts().into_inner();

    // Take an initial backup for replication worker to recover from.
    let rt = tokio::runtime::Runtime::new().unwrap();
    let backup_config = backup::BackupConfig {
        dfs: dfs_config.clone(),
        skip_keyspace_meta: true,
        backup_delay: ReadableDuration::millis(1),
        ..Default::default()
    };
    let backup_worker = backup_worker::BackupWorker::new(
        backup_config,
        pd_client.clone(),
        Duration::ZERO,
        Duration::from_secs(1),
    );
    rt.block_on(backup_worker.instant_backup())
        .expect("instant_backup");

    // Start a CloudWorker with replication worker enabled.
    let worker_port = alloc_port();
    let grpc_port = alloc_port();
    let data_dir = tempfile::Builder::new()
        .prefix("rep_worker_")
        .tempdir()
        .unwrap();

    let mut worker_conf = cloud_worker::Config::default();
    worker_conf.io_capacity.enabled = false;
    worker_conf.addr = format!("127.0.0.1:{worker_port}");
    worker_conf.pd = PdConfig::new(cluster.pd_endpoints().to_vec());
    worker_conf.dfs = dfs_config.clone();
    worker_conf.data_dir = data_dir.path().display().to_string();
    worker_conf.replication_worker.enabled = true;
    worker_conf.replication_worker.lazy_load.enabled = true;
    worker_conf.replication_worker.enable_resolve_lock = true;
    worker_conf.replication_worker.grpc_addr = format!("127.0.0.1:{grpc_port}");
    worker_conf.replication_worker.advertise_addr =
        worker_conf.replication_worker.grpc_addr.clone();
    worker_conf.replication_worker.sync_interval = ReadableDuration::secs(1);
    worker_conf.replication_worker.report_region_interval = ReadableDuration::secs(1);
    worker_conf.replication_worker.merged_engine.mem_table_size = cluster.get_mem_table_size();
    let merged_store_id = worker_conf.replication_worker.merged_engine.merged_store_id;

    let mut worker = CloudWorker::new(worker_conf.clone(), None, 2, pd_client.clone());
    worker.start();

    // Failpoints:
    // - Skip eager pinned loading on keyspace add so meta shards start unloaded.
    // - Keep per-region load failing until this test removes the failpoint. This
    //   keeps the "no automatic retry" phase deterministic.
    let _failpoints = FailpointGuard::new()
        .cfg("merged_engine::skip_load_pinned_shards", "1*return")
        .cfg("merged_engine::load_region_shard_err", "return");

    // Add keyspace to replication worker.
    let keyspace_svc = KeyspaceTestService::new(
        KEYSPACE_ID,
        merged_store_id,
        worker_conf.replication_worker.advertise_addr.clone(),
    );
    let http = hyper::Client::new();
    let add_keyspace_uri = Uri::from_str(&format!(
        "http://{}/cdc/keyspace?keyspace_id={KEYSPACE_ID}",
        worker.addr()
    ))
    .unwrap();
    let add_keyspace_body = format!(
        r#"{{"pd_url":"{}","cdc_addr":"{}"}}"#,
        keyspace_svc.pd_url(),
        keyspace_svc.cdc_addr()
    );
    let req = Request::builder()
        .method(Method::POST)
        .uri(add_keyspace_uri)
        .body(Body::from(add_keyspace_body))
        .unwrap();
    let resp = rt.block_on(http.request(req)).unwrap();
    assert!(resp.status().is_success(), "add keyspace failed");

    must_wait_result(
        || {
            let stores = keyspace_svc
                .pd_client_ext()
                .get_all_stores(true)
                .map_err(|e| format!("{e:?}"))?;
            if stores.iter().any(|s| s.get_id() == merged_store_id) {
                Ok(())
            } else {
                Err(format!("store {merged_store_id} not registered yet"))
            }
        },
        10,
        || "wait replication worker store registered".into(),
    );
    let keyspace_pd_client = keyspace_svc.pd_client_ext();

    let env: Arc<Environment> = Arc::new(EnvBuilder::new().cq_count(1).build());
    let channel = ChannelBuilder::new(env)
        .keepalive_time(Duration::from_secs(1))
        .keepalive_timeout(Duration::from_secs(1))
        .connect(&worker_conf.replication_worker.grpc_addr);
    let tikv = TikvClient::new(channel);

    let prefix_len = ApiV2::get_keyspace_prefix_by_id(KEYSPACE_ID).len();
    let meta_key_inner = meta_key_full[prefix_len..].to_vec();
    let table_key_inner = table_key_full[prefix_len..].to_vec();

    let meta_region = keyspace_pd_client
        .get_region(&encode_bytes(&meta_key_inner))
        .expect("get meta region from pd");
    let mut meta_ctx = Context::default();
    meta_ctx.set_region_id(meta_region.get_id());
    meta_ctx
        .mut_region_epoch()
        .set_version(meta_region.get_region_epoch().get_version());
    meta_ctx
        .mut_region_epoch()
        .set_conf_ver(meta_region.get_region_epoch().get_conf_ver());

    let mut get_req = GetRequest::default();
    get_req.set_context(meta_ctx.clone());
    get_req.set_key(meta_key_inner.clone());
    get_req.set_version(committed_read_ts);

    let mut scan_req = ScanRequest::default();
    scan_req.set_context(meta_ctx.clone());
    scan_req.set_start_key(vec![b'm']);
    scan_req.set_end_key(vec![b'n']);
    scan_req.set_limit(128);
    scan_req.set_version(committed_read_ts);

    let mut scan_lock_req = ScanLockRequest::default();
    scan_lock_req.set_context(meta_ctx.clone());
    scan_lock_req.set_max_version(0);
    scan_lock_req.set_limit(1);

    let shard_load_total = |result| match result {
        "ok" => REP_SHARD_LOAD_TOTAL.ok.get(),
        "error" => REP_SHARD_LOAD_TOTAL.error.get(),
        "timeout" => REP_SHARD_LOAD_TOTAL.timeout.get(),
        "canceled" => REP_SHARD_LOAD_TOTAL.canceled.get(),
        "destroyed" => REP_SHARD_LOAD_TOTAL.destroyed.get(),
        _ => unreachable!("unexpected shard load result label: {}", result),
    };
    let baseline_error_loads = shard_load_total("error");
    let baseline_ok_loads = shard_load_total("ok");

    // Keep re-triggering ensure_pinned load until at least one load attempt is
    // observed as failed. The first trigger can race with region-info readiness.
    let mut first_failure_observed = false;
    for _ in 0..20 {
        let get_resp = tikv.kv_get(&get_req).unwrap();
        assert!(
            get_resp.has_region_error() && get_resp.get_region_error().has_server_is_busy(),
            "expected server_is_busy on missing pinned shard, got: {:?}",
            get_resp
        );
        if try_wait(|| shard_load_total("error") > baseline_error_loads, 1) {
            first_failure_observed = true;
            break;
        }
    }
    assert!(
        first_failure_observed,
        "first load attempt has not failed yet, baseline={}, current={}",
        baseline_error_loads,
        shard_load_total("error")
    );

    // Failed pinned loads should not retry in background. Keep polling with
    // `kv_scan_lock` (which never triggers pinned loading) and verify metrics
    // remain unchanged.
    sleep(Duration::from_secs(1));
    let error_after_first_failure = shard_load_total("error");
    sleep(Duration::from_secs(1));
    let error_after_wait = shard_load_total("error");
    let ok_after_wait = shard_load_total("ok");
    assert_eq!(
        error_after_wait, error_after_first_failure,
        "expected no automatic retry after a pinned shard load failure"
    );
    assert_eq!(
        ok_after_wait, baseline_ok_loads,
        "expected no automatic successful load without new kv_get/kv_scan trigger"
    );

    let scan_lock_resp = tikv.kv_scan_lock(&scan_lock_req).unwrap();
    assert!(
        scan_lock_resp.has_region_error()
            && scan_lock_resp.get_region_error().has_region_not_found(),
        "expected region_not_found before explicit retry trigger, got: {:?}",
        scan_lock_resp
    );

    // Allow the next explicit read trigger to succeed loading the pinned shard.
    fail::remove("merged_engine::load_region_shard_err");

    // Trigger retry explicitly via a second read request.
    let scan_resp = tikv.kv_scan(&scan_req).unwrap();
    assert!(
        scan_resp.has_region_error() && scan_resp.get_region_error().has_server_is_busy(),
        "expected server_is_busy on missing pinned shard, got: {:?}",
        scan_resp
    );

    must_wait_result(
        || {
            let ok_loads = shard_load_total("ok");
            if ok_loads > baseline_ok_loads {
                Ok(())
            } else {
                Err(format!(
                    "retry not completed yet, baseline={}, current={ok_loads}",
                    baseline_ok_loads
                ))
            }
        },
        60,
        || "wait pinned shard loaded after kv_scan retry trigger".into(),
    );

    must_wait_result(
        || {
            let resp = tikv
                .kv_scan_lock(&scan_lock_req)
                .map_err(|e| format!("{e:?}"))?;
            if resp.has_region_error() {
                Err(format!("region_error: {:?}", resp.get_region_error()))
            } else {
                Ok(())
            }
        },
        60,
        || "wait pinned shard loaded after retry".into(),
    );

    // The pinned meta shard should now be readable.
    must_wait_result(
        || {
            let resp = tikv.kv_get(&get_req).map_err(|e| format!("{e:?}"))?;
            if resp.has_region_error() {
                return Err(format!("region_error: {:?}", resp.get_region_error()));
            }
            if resp.get_not_found() {
                return Err("kv_get not_found".to_string());
            }
            if resp.get_value() != meta_value.as_slice() {
                return Err(format!("unexpected value: {:?}", resp.get_value()));
            }
            Ok(())
        },
        60,
        || "wait kv_get meta key success".into(),
    );

    let scan_resp = tikv.kv_scan(&scan_req).unwrap();
    assert!(
        !scan_resp.has_region_error(),
        "region_error: {:?}",
        scan_resp.get_region_error()
    );
    assert!(
        scan_resp
            .get_pairs()
            .iter()
            .any(|pair| pair.get_key() == meta_key_inner && pair.get_value() == meta_value),
        "schema version kv not found in scan pairs: {:?}",
        scan_resp.get_pairs()
    );

    // Non-meta reads should not auto-load shards in lazy mode.
    let table_region = keyspace_pd_client
        .get_region(&encode_bytes(&table_key_inner))
        .expect("get table region from pd");
    let mut table_ctx = Context::default();
    table_ctx.set_region_id(table_region.get_id());
    table_ctx
        .mut_region_epoch()
        .set_version(table_region.get_region_epoch().get_version());
    table_ctx
        .mut_region_epoch()
        .set_conf_ver(table_region.get_region_epoch().get_conf_ver());

    let mut table_scan_req = ScanRequest::default();
    table_scan_req.set_context(table_ctx.clone());
    // Empty start/end means full-region scan in TiKV API.
    table_scan_req.set_start_key(vec![]);
    table_scan_req.set_end_key(vec![]);
    table_scan_req.set_limit(1);
    table_scan_req.set_version(committed_read_ts);
    let table_scan_resp = tikv.kv_scan(&table_scan_req).unwrap();
    assert!(
        table_scan_resp.has_region_error()
            && table_scan_resp.get_region_error().has_region_not_found(),
        "expected region_not_found for unloaded non-meta shard scan, got: {:?}",
        table_scan_resp
    );

    let mut table_scan_lock_req = ScanLockRequest::default();
    table_scan_lock_req.set_context(table_ctx.clone());
    table_scan_lock_req.set_max_version(0);
    table_scan_lock_req.set_limit(1);
    let table_scan_lock_resp = tikv.kv_scan_lock(&table_scan_lock_req).unwrap();
    assert!(
        table_scan_lock_resp.has_region_error()
            && table_scan_lock_resp
                .get_region_error()
                .has_region_not_found(),
        "expected region_not_found for unloaded non-meta shard, got: {:?}",
        table_scan_lock_resp
    );

    let mut table_get_req = GetRequest::default();
    table_get_req.set_context(table_ctx);
    table_get_req.set_key(table_key_inner);
    table_get_req.set_version(committed_read_ts);
    let table_get_resp = tikv.kv_get(&table_get_req).unwrap();
    assert!(
        table_get_resp.has_region_error()
            && table_get_resp.get_region_error().has_region_not_found(),
        "expected region_not_found for unloaded non-meta shard, got: {:?}",
        table_get_resp
    );

    // Give the worker a chance to accidentally load the shard if the ensure-on-read
    // filter is too broad.
    sleep(Duration::from_secs(1));
    let table_scan_lock_resp = tikv.kv_scan_lock(&table_scan_lock_req).unwrap();
    assert!(
        table_scan_lock_resp.has_region_error()
            && table_scan_lock_resp
                .get_region_error()
                .has_region_not_found(),
        "expected non-meta shard to stay unloaded, got: {:?}",
        table_scan_lock_resp
    );

    worker.shutdown();
    cluster.stop();
    oss.shutdown();
}
