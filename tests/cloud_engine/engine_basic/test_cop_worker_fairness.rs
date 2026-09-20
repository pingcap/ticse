// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Opt-in local experiment using the real HTTP worker and KVEngine snapshots.
//! See tools/cop-worker-bench/README.md. No production benchmark hooks are
//! used.

use std::{
    fs::{self, File},
    io::{BufWriter, Write},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use api_version::ApiV2;
use bytes::Bytes;
use cloud_worker::CloudWorker;
use hyper::{Body, Client, Request, client::HttpConnector};
use kvproto::{coprocessor, kvrpcpb::ApiVersion};
use protobuf::Message;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use test_cloud_server::{
    ServerCluster, ServerClusterBuilder, TikvConfigExt, TikvWorkerOptions, client::ClusterClient,
};
use test_coprocessor::{ColumnBuilder, DagSelect, TYPE_LONG, Table, TableBuilder};
use tidb_query_datatype::{
    codec::{Datum, datum, table},
    expr::EvalContext,
};
use tikv_util::{config::ReadableSize, http::CONTENT_TYPE_PROTOBUF};
use tokio::{task::JoinHandle, time::Instant};

use crate::alloc_node_id;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Profile {
    threads: usize,
    victim_rows: usize,
    offender_rows: usize,
    victim_qps: f64,
    offender_qps: f64,
    steady_secs: f64,
    burst_secs: f64,
    recovery_secs: f64,
    drain_secs: f64,
    timeout_ms: u64,
    on_slice_us: u64,
    /// Cache SST files/segments across requests. With IA disabled, snapshot
    /// construction downloads full SSTs again, even after a warm COUNT scan.
    #[serde(default)]
    warm_ia: bool,
}

impl Profile {
    fn duration(&self) -> f64 {
        self.steady_secs + self.burst_secs + self.recovery_secs
    }

    fn validate(&self) {
        assert!((1..=64).contains(&self.threads));
        assert!((1..=10_000_000).contains(&self.victim_rows));
        assert!((1..=10_000_000).contains(&self.offender_rows));
        for value in [
            self.victim_qps,
            self.offender_qps,
            self.steady_secs,
            self.burst_secs,
            self.recovery_secs,
            self.drain_secs,
        ] {
            assert!(value.is_finite() && value >= 0.0);
        }
        assert!(self.duration() > 0.0 && self.duration() <= 3600.0);
        assert!(self.victim_qps + self.offender_qps > 0.0);
        assert!((1..=120_000).contains(&self.timeout_ms));
        assert!(self.drain_secs <= 120.0);
        assert!((100..=100_000).contains(&self.on_slice_us));
        // Bound only harness memory. This is not a CPU/QPS acceptance gate.
        assert!(
            self.victim_qps * self.duration() + self.offender_qps * self.burst_secs <= 100_000.0
        );
    }

    fn phase(&self, seconds: f64) -> &'static str {
        if seconds < self.steady_secs {
            "steady"
        } else if seconds < self.steady_secs + self.burst_secs {
            "burst"
        } else {
            "recovery"
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RunConfig {
    arm: String,
    profile: Profile,
    output: PathBuf,
}

/// Keep the only P2 configuration dependency here. Reading the serialized
/// schema permits building on P1, but never silently labels P1 execution ON.
fn configure_worker(config: cloud_worker::Config, run: &RunConfig) -> cloud_worker::Config {
    let mut value = serde_json::to_value(config).unwrap();
    let supported = value.get("coprocessor-fairness").is_some();
    assert!(run.arm == "off" || run.arm == "on");
    assert!(
        run.arm != "on" || supported,
        "this build has no P2 coprocessor-fairness configuration; ON is unavailable"
    );
    if supported {
        value["coprocessor-fairness"] = json!({
            "enabled": run.arm == "on", "use-wall-time": true,
            "max-time-slice-us": run.profile.on_slice_us, "slice-precharge-us": 0,
            "max-tasks-per-keyspace": 2048, "max-read-cpu-ratio": 0.0,
        });
    }
    let mut config: cloud_worker::Config = serde_json::from_value(value).unwrap();
    config.validate().unwrap();
    let effective = serde_json::to_value(&config).unwrap();
    if supported {
        assert_eq!(
            effective["coprocessor-fairness"]["enabled"],
            run.arm == "on"
        );
        assert_eq!(effective["coprocessor-fairness"]["max-read-cpu-ratio"], 0.0);
        assert_eq!(
            effective["coprocessor-fairness"]["max-time-slice-us"],
            run.profile.on_slice_us
        );
    }
    config
}

#[derive(Clone)]
struct Tenant {
    name: &'static str,
    keyspace: u32,
    rows: usize,
    body: Bytes,
}

fn tenant_key(keyspace: u32, key: &[u8]) -> Vec<u8> {
    let mut encoded = ApiV2::get_txn_keyspace_prefix(keyspace);
    encoded.extend_from_slice(key);
    encoded
}

fn prepare_tenant(
    cluster: &ServerCluster,
    client: &mut ClusterClient,
    table: &Table,
    name: &'static str,
    keyspace: u32,
    rows: usize,
    timeout_ms: u64,
) -> Tenant {
    client.split_keyspace(keyspace);
    for start in (0..rows).step_by(1000) {
        client.put_kv(
            start..(start + 1000).min(rows),
            |i| tenant_key(keyspace, &table::encode_row_key(table.id, i as i64)),
            |i| {
                table::encode_row(
                    &mut EvalContext::default(),
                    vec![Datum::I64(i as i64)],
                    &[table["id"].id],
                )
                .unwrap()
            },
        );
    }
    let ts = client.get_ts();
    let mut range = table.get_record_range_all();
    range.set_start(tenant_key(keyspace, range.get_start()));
    range.set_end(tenant_key(keyspace, range.get_end()));
    // Keep repeated memtable decoding on Tokio from becoming the intended
    // contention. Scan real SSTs, warmed through the worker before measurement.
    let region_id = client.get_region_id(range.get_start());
    cluster.flush_memtable(region_id).unwrap();
    assert!(cluster.wait_for_memtable_flushed(region_id, Duration::from_secs(60)));
    let (memtable, changes, mut context) = client
        .get_memtable_snapshot(None, ts.into_inner(), vec![range.clone()])
        .unwrap();
    context.set_keyspace_id(keyspace);
    context.set_api_version(ApiVersion::V2);
    context.set_max_execution_duration_ms(timeout_ms);
    context.set_record_time_stat(true);
    context.set_record_scan_stat(true);
    context.set_resource_group_tag(format!("cop-worker-bench-{name}").into_bytes());
    // COUNT scans all rows and keeps the response small, so response bandwidth
    // does not become the intended CPU-contention workload.
    let mut request = DagSelect::from(table)
        .count(&table["id"])
        .key_ranges(vec![range])
        .start_ts(ts)
        .build();
    request.set_context(context);
    let body = tikv::coprocessor::remote_dispatcher::encode_remote_cop_request(
        &request.write_to_bytes().unwrap(),
        &memtable,
        &changes,
    );
    Tenant {
        name,
        keyspace,
        rows,
        body: Bytes::from(body),
    }
}

#[derive(Debug, Serialize)]
struct Sample {
    id: usize,
    tenant: &'static str,
    keyspace: u32,
    phase: &'static str,
    due_s: f64,
    dispatch_s: Option<f64>,
    finish_s: f64,
    outcome: String,
    http_status: Option<u16>,
    pool: Option<Value>,
    process_ns: Option<u64>,
}

#[derive(Clone)]
struct Driver {
    client: Client<HttpConnector>,
    url: String,
    start: Instant,
    timeout: Duration,
}

impl Driver {
    async fn request(&self, tenant: &Tenant) -> Result<(u16, coprocessor::Response), String> {
        let request = Request::post(&self.url)
            .header(hyper::header::ACCEPT, CONTENT_TYPE_PROTOBUF)
            .body(Body::from(tenant.body.clone()))
            .unwrap();
        let response = self
            .client
            .request(request)
            .await
            .map_err(|e| format!("transport: {e}"))?;
        let status = response.status().as_u16();
        let body = hyper::body::to_bytes(response)
            .await
            .map_err(|e| format!("body: {e}"))?;
        if status != 200 {
            return Err(format!("http:{status}"));
        }
        let mut response = coprocessor::Response::default();
        response
            .merge_from_bytes(&body)
            .map_err(|e| format!("protobuf: {e}"))?;
        if response.has_region_error() {
            return Err(format!("region: {:?}", response.get_region_error()));
        }
        if response.has_locked() {
            return Err("locked".into());
        }
        if !response.get_other_error().is_empty() {
            return Err(response.get_other_error().into());
        }
        let mut select = tipb::SelectResponse::default();
        select
            .merge_from_bytes(response.get_data())
            .map_err(|e| format!("select: {e}"))?;
        if select.has_error() {
            return Err(format!("dag: {:?}", select.get_error()));
        }
        let mut counts = Vec::new();
        for chunk in select.get_chunks() {
            counts.extend(
                datum::decode(&mut chunk.get_rows_data()).map_err(|e| format!("row: {e}"))?,
            );
        }
        if counts != vec![Datum::U64(tenant.rows as u64)]
            && counts != vec![Datum::I64(tenant.rows as i64)]
        {
            return Err(format!(
                "wrong count: expected {}, got {counts:?}",
                tenant.rows
            ));
        }
        Ok((status, response))
    }

    async fn sample(
        &self,
        tenant: Tenant,
        id: usize,
        phase: &'static str,
        due_s: f64,
        dispatch_s: f64,
    ) -> Sample {
        // Deadline starts at dispatch, matching the HTTP client's timeout. The
        // separate offered latency also includes generator delay from due_s.
        let result = tokio::time::timeout(self.timeout, self.request(&tenant)).await;
        let mut sample = Sample {
            id,
            tenant: tenant.name,
            keyspace: tenant.keyspace,
            phase,
            due_s,
            dispatch_s: Some(dispatch_s),
            finish_s: self.start.elapsed().as_secs_f64(),
            outcome: String::new(),
            http_status: None,
            pool: None,
            process_ns: None,
        };
        match result {
            Err(_) => sample.outcome = "timeout".into(),
            Ok(Err(error)) => {
                sample.http_status = error.strip_prefix("http:").and_then(|v| v.parse().ok());
                sample.outcome = error;
            }
            Ok(Ok((status, response))) => {
                sample.http_status = Some(status);
                sample.outcome = "ok".into();
                let details = response.get_exec_details_v2();
                sample.process_ns = Some(details.get_time_detail_v2().get_process_wall_time_ns());
                if details.has_read_pool_task_details() {
                    let p = details.get_read_pool_task_details();
                    sample.pool = Some(json!({ "polls": p.get_poll_count(),
                        "cpu_ns": p.get_poll_cpu_nanos(), "wall_ns": p.get_poll_wall_nanos(),
                        "queue_ns": p.get_total_queue_wait_nanos(),
                        "wake_ns": p.get_total_wake_wait_nanos() }));
                }
            }
        }
        sample
    }
}

struct Pending {
    tenant: Tenant,
    id: usize,
    phase: &'static str,
    due_s: f64,
    dispatch: Arc<AtomicU64>,
    handle: JoinHandle<Sample>,
}

async fn generate(driver: Driver, tenant: Tenant, profile: Profile) -> Vec<Pending> {
    let (offset, duration, qps) = if tenant.name == "victim" {
        (0.0, profile.duration(), profile.victim_qps)
    } else {
        (
            profile.steady_secs,
            profile.burst_secs,
            profile.offender_qps,
        )
    };
    let mut pending = Vec::new();
    if qps == 0.0 {
        return pending;
    }
    // Half-open arrival window. Late generation does not skip due requests or
    // reduce the victim's offered rate when the worker is overloaded.
    for id in 0..(duration * qps).ceil() as usize {
        let due_s = offset + id as f64 / qps;
        tokio::time::sleep_until(driver.start + Duration::from_secs_f64(due_s)).await;
        let phase = profile.phase(due_s);
        let request_driver = driver.clone();
        let request_tenant = tenant.clone();
        let dispatch = Arc::new(AtomicU64::new(u64::MAX));
        let started = dispatch.clone();
        let handle = tokio::spawn(async move {
            let dispatch_s = request_driver.start.elapsed().as_secs_f64();
            started.store(dispatch_s.to_bits(), Ordering::Relaxed);
            request_driver
                .sample(request_tenant, id, phase, due_s, dispatch_s)
                .await
        });
        pending.push(Pending {
            tenant: tenant.clone(),
            id,
            phase,
            due_s,
            dispatch,
            handle,
        });
    }
    pending
}

async fn run_load(driver: Driver, tenants: [Tenant; 2], profile: Profile, output: &Path) {
    let victim = tokio::spawn(generate(
        driver.clone(),
        tenants[0].clone(),
        profile.clone(),
    ));
    let offender = tokio::spawn(generate(
        driver.clone(),
        tenants[1].clone(),
        profile.clone(),
    ));
    let mut pending = victim.await.unwrap();
    pending.extend(offender.await.unwrap());
    let deadline = driver.start + Duration::from_secs_f64(profile.duration() + profile.drain_secs);
    let mut writer = BufWriter::new(File::create(output.join("samples.jsonl")).unwrap());
    for mut request in pending {
        let sample = if request.handle.is_finished() {
            request.handle.await.expect("measured client panicked")
        } else {
            match tokio::time::timeout_at(deadline, &mut request.handle).await {
                Ok(result) => result.expect("measured client panicked"),
                Err(_) => {
                    request.handle.abort();
                    // Abort wins or returns a completion racing with the deadline.
                    match request.handle.await {
                        Ok(sample) => sample,
                        Err(error) if error.is_cancelled() => Sample {
                            id: request.id,
                            tenant: request.tenant.name,
                            keyspace: request.tenant.keyspace,
                            phase: request.phase,
                            due_s: request.due_s,
                            dispatch_s: {
                                let bits = request.dispatch.load(Ordering::Relaxed);
                                (bits != u64::MAX).then(|| f64::from_bits(bits))
                            },
                            finish_s: driver.start.elapsed().as_secs_f64(),
                            outcome: "censored".into(),
                            http_status: None,
                            pool: None,
                            process_ns: None,
                        },
                        Err(error) => panic!("measured client failed: {}", error),
                    }
                }
            }
        };
        serde_json::to_writer(&mut writer, &sample).unwrap();
        writeln!(writer).unwrap();
    }
    writer.flush().unwrap();
    // With zero-rate phases, generation can finish before recovery ends.
    tokio::time::sleep_until(driver.start + Duration::from_secs_f64(profile.duration())).await;
}

fn start_metrics(output: &Path, start: Instant) -> (mpsc::Sender<()>, thread::JoinHandle<()>) {
    let (stop_tx, stop_rx) = mpsc::channel();
    let output = output.to_owned();
    let handle = thread::spawn(move || {
        let mut writer = BufWriter::new(File::create(output.join("metrics.jsonl")).unwrap());
        loop {
            let dump = tikv_util::metrics::dump(false);
            let text = dump
                .lines()
                .filter(|line| {
                    line.starts_with("tikv_worker_")
                        || line.starts_with("tikv_yatp_pool_")
                        || line.starts_with("kv_engine_ia_")
                        || line.starts_with("kv_engine_dfs_")
                        || line.starts_with("kv_engine_strict_file_memory_")
                })
                .collect::<Vec<_>>()
                .join("\n");
            serde_json::to_writer(
                &mut writer,
                &json!({"at_s": start.elapsed().as_secs_f64(),
                "prometheus": text}),
            )
            .unwrap();
            writeln!(writer).unwrap();
            writer.flush().unwrap();
            if !matches!(
                stop_rx.recv_timeout(Duration::from_secs(1)),
                Err(mpsc::RecvTimeoutError::Timeout)
            ) {
                break;
            }
        }
    });
    (stop_tx, handle)
}

#[test]
#[ignore = "manual HTTP worker experiment; use tools/cop-worker-bench/run.py"]
fn local_cop_worker_fairness() {
    let path = std::env::var("COP_WORKER_BENCH_CONFIG").expect("missing run config");
    let run: RunConfig = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
    run.profile.validate();
    fs::create_dir_all(&run.output).unwrap();
    // Check the P2 switch before creating a cluster or loading data.
    let _ = configure_worker(cloud_worker::Config::default(), &run);
    let node = alloc_node_id();
    let mut cluster = ServerClusterBuilder::new(vec![node], |_, config| {
        config.rocksdb.writecf.write_buffer_size = ReadableSize::mb(64);
        config.rocksdb.writecf.block_size = ReadableSize::kb(16);
        config.disable_ia();
        config.readpool.unified.keyspace_fairness.enabled = false;
        config.resource_control.cpu_throttle.enabled = false;
        // The integration fixture randomizes these settings for correctness
        // coverage. Freeze them for the experiment's paired runs.
        let defaults = tikv::config::TikvConfig::default();
        config.rfengine.rlog_file_size = ReadableSize::kb(64);
        config.rfengine.enable_compact_rate_limiter = false;
        config.rfengine.snapshot_rlog_multipart_upload_threshold =
            defaults.rfengine.snapshot_rlog_multipart_upload_threshold;
        config.rfengine.snapshot_rlog_multipart_upload_part_size =
            defaults.rfengine.snapshot_rlog_multipart_upload_part_size;
        config.rfengine.snapshot_rlog_multipart_upload_concurrency =
            defaults.rfengine.snapshot_rlog_multipart_upload_concurrency;
        config.rfengine.epoch_rotate_len = 8;
        config.rfengine.delay_compaction_epoches = 4;
        config.kvengine.value_cache_double_check = false;
    })
    .pd_server_cnt(1)
    .build_ext();
    let worker_id = alloc_node_id();
    let mut options = TikvWorkerOptions {
        threads_cnt: run.profile.threads,
        register: false,
        cop_block_cache_size: ReadableSize::mb(64),
        ..Default::default()
    };
    if run.profile.warm_ia {
        options.ia_mem_cap = ReadableSize::mb(512).0;
        options.ia_disk_cap = ReadableSize::gb(1).0;
    } else {
        options.disable_ia();
    }
    cluster.generate_tikv_worker_configs(vec![worker_id], options);
    let worker_config = configure_worker(cluster.tikv_worker_configs()[&worker_id].clone(), &run);
    assert_eq!(worker_config.is_ia_enabled(), run.profile.warm_ia);
    let effective = serde_json::to_value(&worker_config).unwrap();
    let url = format!("http://{}/coprocessor", worker_config.addr);
    let table = TableBuilder::new()
        .add_col(
            "id",
            ColumnBuilder::new()
                .col_type(TYPE_LONG)
                .primary_key(true)
                .build(),
        )
        .build();
    let mut client = cluster.new_client();
    let victim = prepare_tenant(
        &cluster,
        &mut client,
        &table,
        "victim",
        1,
        run.profile.victim_rows,
        run.profile.timeout_ms,
    );
    let offender = prepare_tenant(
        &cluster,
        &mut client,
        &table,
        "offender",
        2,
        run.profile.offender_rows,
        run.profile.timeout_ms,
    );
    // Fixture setup ends before measurement. All replayed snapshots stay owned
    // by this cluster until the worker and measured clients have shut down.
    let mut worker = CloudWorker::new(
        worker_config,
        None,
        run.profile.threads,
        cluster.get_pure_pd_client(),
    );
    worker.start();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let mut driver = Driver {
        client: Client::new(),
        url,
        start: Instant::now(),
        timeout: Duration::from_millis(run.profile.timeout_ms),
    };
    let warmup: Vec<_> = (0..if run.profile.warm_ia { 2 } else { 1 })
        .flat_map(|pass| [&victim, &offender].map(|tenant| (pass, tenant)))
        .map(|(pass, tenant)| {
            let start = Instant::now();
            let result = runtime
                .block_on(async {
                    tokio::time::timeout(driver.timeout, driver.request(tenant)).await
                })
                .expect("warmup timeout")
                .expect("warmup failed");
            assert_eq!(
                result.1.get_exec_details_v2().has_read_pool_task_details(),
                run.arm == "on"
            );
            json!({"tenant": tenant.name, "pass": pass + 1, "seconds": start.elapsed().as_secs_f64(),
            "keyspace": tenant.keyspace, "rows": tenant.rows, "body_bytes": tenant.body.len()})
        })
        .collect();
    driver.start = Instant::now();
    let measurement_start_unix_s = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs_f64();
    fs::write(
        run.output.join("fixture.json"),
        serde_json::to_vec_pretty(&json!({
            "schema": 1, "arm": run.arm, "profile": run.profile,
            "path": "CloudWorker HTTP /coprocessor -> real COUNT DAG",
            "worker_count": 1, "worker_threads": run.profile.threads,
            "fairness": effective.get("coprocessor-fairness"),
            "limiter": effective.get("coprocessor-limiter"),
            "cpu_quota": tikv_util::sys::SysQuota::cpu_cores_quota(),
            "slice_us": if run.arm == "on" { run.profile.on_slice_us } else { 3000 },
            "warmup": warmup, "ia": run.profile.warm_ia, "global_gate": false,
            "ia_config": effective.get("ia"),
            "dfs_max_read_throughput": effective["dfs"]["max-read-throughput"],
            "measurement_start_unix_s": measurement_start_unix_s,
            "latency_scope": "worker HTTP client, not SQL E2E",
        }))
        .unwrap(),
    )
    .unwrap();
    let (stop, sampler) = start_metrics(&run.output, driver.start);
    runtime.block_on(run_load(
        driver,
        [victim, offender],
        run.profile,
        &run.output,
    ));
    stop.send(()).unwrap();
    sampler.join().unwrap();
    worker.shutdown();
    cluster.stop();
    fs::write(run.output.join("complete"), b"ok\n").unwrap();
}
