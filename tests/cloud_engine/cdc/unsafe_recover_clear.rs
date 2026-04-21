// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::Arc,
    thread,
    time::Duration,
};

use api_version::ApiV2;
use futures::executor::block_on;
use http::{Method, Request, StatusCode};
use hyper::Body;
use kvengine::{Engine, ShardMeta, ShardStats, dfs::new_dfs_from_config};
use native_br::{backup, backup_worker};
use pd_client::PdClient;
use replication_worker::{
    CdcMsg, ReplicationScheduler, ReplicationWorker, ReplicationWorkerConfig,
};
use test_cloud_server::{
    ServerCluster, ServerClusterBuilder, alloc_node_id_vec,
    client::ClusterClient,
    keyspace::{CreateKeyspaceOptions, make_row_key},
    move_region_to_voter_stores, must_wait_result,
    oss::{ObjectStorageService, prepare_dfs},
    ticdc::KeyspaceTestService,
    util::RawRegion,
};
use test_util::{alloc_port, init_log_for_test};
use tikv::config::TikvConfig;
use tikv_util::{config::ReadableDuration, sys::thread::StdThreadBuildWrapper, warn};

use crate::new_security_config;

const WAIT_SECS: usize = 60;
const REGION_REPLICA_COUNT: usize = 3;

#[derive(Clone, Debug, PartialEq, Eq)]
struct StableShardStats {
    id: u64,
    ver: u64,
    kv_size: u64,
    entries: usize,
    max_ts: u64,
}

impl From<ShardStats> for StableShardStats {
    fn from(stats: ShardStats) -> Self {
        Self {
            id: stats.id,
            ver: stats.ver,
            kv_size: stats.kv_size,
            entries: stats.entries,
            max_ts: stats.max_ts,
        }
    }
}

struct UnsafeRecoverFixture {
    _tmp_dir: tempfile::TempDir,
    _oss: ObjectStorageService,
    _worker_dir: tempfile::TempDir,
    _runtime: Arc<tokio::runtime::Runtime>,
    backup_rt: tokio::runtime::Runtime,
    cluster: ServerCluster,
    scheduler: ReplicationScheduler,
    rep_kv: Engine,
    worker_handle: Option<thread::JoinHandle<()>>,
    _keyspace_svc: KeyspaceTestService,
    keyspace_id: u32,
    regions: Vec<RawRegion>,
    group0_store_ids: Vec<u64>,
    group0_leader_store_id: u64,
}

impl UnsafeRecoverFixture {
    fn new(test_name: &str) -> Self {
        // Prepare DFS-backed test resources and runtimes for backup and
        // replication worker startup.
        let (_tmp_dir, _oss, dfs_config) = prepare_dfs(test_name);
        let runtime = Arc::new(
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(4)
                .thread_name("unsafe-recover-clear")
                .enable_all()
                .build()
                .unwrap(),
        );
        let backup_rt = tokio::runtime::Runtime::new().unwrap();

        // Build a 6-store upstream cluster and split it into two store
        // groups so tests can switch a region between included and skipped
        // sources.
        let nodes = alloc_node_id_vec(6);
        let cluster = ServerClusterBuilder::new(nodes, |_, conf: &mut TikvConfig| {
            conf.dfs = dfs_config.clone();
            conf.rfengine.lightweight_backup = true;
        })
        .pd_server_cnt(1)
        .build();
        cluster.wait_region_replicated(&[], REGION_REPLICA_COUNT);

        let pd_client = cluster.get_pd_client();
        pd_client.disable_default_operator();

        let mut nodes = cluster.get_nodes();
        nodes.sort_unstable();
        let group0_nodes = nodes[..3].to_vec();
        let group1_nodes = nodes[3..].to_vec();
        let group0_store_ids = group0_nodes
            .iter()
            .map(|node_id| cluster.get_store_id(*node_id))
            .collect::<Vec<_>>();
        let group1_store_ids = group1_nodes
            .iter()
            .map(|node_id| cluster.get_store_id(*node_id))
            .collect::<Vec<_>>();
        let group1_store_addrs = group1_nodes
            .iter()
            .map(|node_id| cluster.get_node_config(*node_id).server.addr.clone())
            .collect::<Vec<_>>();
        let group0_leader_store_id = group0_store_ids[0];
        let group1_leader_store_id = group1_store_ids[0];

        // Move every existing upstream region onto group 0 so the test
        // keyspace starts from a known baseline before we relocate it.
        let all_regions = block_on(pd_client.scan_regions(vec![], vec![], 1024)).unwrap();
        for region in all_regions {
            move_region_to_voter_stores(
                &cluster,
                pd_client.as_ref(),
                region.get_region().get_id(),
                &group0_store_ids,
                group0_leader_store_id,
            );
        }

        // Create a multi-region keyspace and write data so the worker
        // has several downstream shards to clear later.
        let mut client = cluster.new_client();
        let keyspace_client = backup_rt.block_on(cluster.new_keyspace_client());
        let (keyspace_id, table_id) =
            create_keyspace_with_one_table(&backup_rt, &cluster, &mut client, test_name);
        split_table_rows(&cluster, &mut client, keyspace_id, table_id);
        backup_rt
            .block_on(keyspace_client.keyspace_put_kv(
                keyspace_id,
                table_id,
                0..150,
                |i| format!("k{i:08}").into_bytes(),
                |i| format!("value-{i:08}").into_bytes(),
            ))
            .unwrap();

        // Move the keyspace onto group 1 and record its region versions,
        // which becomes the worker's included replay source at bootstrap time.
        let mut regions = scan_keyspace_regions_upstream(&mut client, keyspace_id);
        assert_regions_on_store_group(&regions, &group0_store_ids);
        move_regions_to_group(
            &cluster,
            pd_client.as_ref(),
            &regions,
            &group1_store_ids,
            group1_leader_store_id,
        );
        regions = scan_keyspace_regions_upstream(&mut client, keyspace_id);
        assert_regions_on_store_group(&regions, &group1_store_ids);
        let expected_versions = region_versions(&regions);

        // Take a lightweight backup so the replication worker can load
        // the initial downstream snapshot before replay starts.
        take_lightweight_backup(&backup_rt, &dfs_config, cluster.get_pure_pd_client());

        // Start a replication worker that only replays WAL from group 1,
        // matching the included-store precondition in the design.
        let worker_dir = tempfile::Builder::new()
            .prefix("unsafe-recover-clear-worker-")
            .tempdir()
            .unwrap();
        let mut worker_cfg = ReplicationWorkerConfig {
            enabled: true,
            grpc_addr: format!("127.0.0.1:{}", alloc_port()),
            advertise_addr: String::new(),
            sync_interval: ReadableDuration::secs(1),
            report_region_interval: ReadableDuration::secs(1),
            include_only_store_addr_keywords: group1_store_addrs,
            ..Default::default()
        };
        worker_cfg.advertise_addr = worker_cfg.grpc_addr.clone();
        worker_cfg.merged_engine.mem_table_size = cluster.get_mem_table_size();

        let dfs = new_dfs_from_config(dfs_config);
        let mut worker = ReplicationWorker::new(
            cluster.get_pure_pd_client(),
            cluster.pd_endpoints().to_vec(),
            dfs,
            worker_dir.path().display().to_string(),
            new_security_config(),
            worker_cfg.clone(),
            runtime.clone(),
        )
        .unwrap();
        let scheduler = worker.scheduler();
        let rep_kv = worker.test_kv_engine();
        let worker_handle = thread::Builder::new()
            .name("unsafe-recover-clear-worker".to_owned())
            .spawn_wrapper(move || tikv_util::init_task_local_sync(|| worker.run()))
            .unwrap();

        // Register the keyspace and wait until downstream shard metas
        // and data match the upstream state on the included store group.
        wait_keyspace_shard_metas_ready(&scheduler, keyspace_id, &expected_versions);
        let keyspace_svc = KeyspaceTestService::new(
            keyspace_id,
            worker_cfg.merged_engine.merged_store_id,
            worker_cfg.advertise_addr,
        );
        add_keyspace_via_scheduler(&scheduler, keyspace_id, &keyspace_svc);
        wait_worker_store_registered(&keyspace_svc, worker_cfg.merged_engine.merged_store_id);
        assert_shard_stats_eventually_match(&cluster, &rep_kv, &regions);

        Self {
            _tmp_dir,
            _oss,
            _worker_dir: worker_dir,
            _runtime: runtime,
            backup_rt,
            cluster,
            scheduler,
            rep_kv,
            worker_handle: Some(worker_handle),
            _keyspace_svc: keyspace_svc,
            keyspace_id,
            regions,
            group0_store_ids,
            group0_leader_store_id,
        }
    }

    fn region_ids(&self) -> Vec<u64> {
        let mut region_ids = self
            .regions
            .iter()
            .map(|region| region.id)
            .collect::<Vec<_>>();
        region_ids.sort_unstable();
        region_ids
    }

    fn move_region_ids_to_group0(&self, region_ids: &[u64]) {
        move_region_ids_to_group(
            &self.cluster,
            self.cluster.get_pd_client().as_ref(),
            region_ids,
            &self.group0_store_ids,
            self.group0_leader_store_id,
        );
        self.assert_region_ids_on_group(region_ids, &self.group0_store_ids);
    }

    fn assert_region_ids_on_group(&self, region_ids: &[u64], expected_store_ids: &[u64]) {
        let actual_regions = self.scan_regions();
        let selected = actual_regions
            .into_iter()
            .filter(|region| region_ids.contains(&region.id))
            .collect::<Vec<_>>();
        assert_eq!(
            selected.len(),
            region_ids.len(),
            "missing regions after move: requested {:?}, actual {:?}",
            region_ids,
            selected.iter().map(|region| region.id).collect::<Vec<_>>(),
        );
        assert_regions_on_store_group(&selected, expected_store_ids);
    }

    fn scan_regions(&self) -> Vec<RawRegion> {
        let mut client = self.cluster.new_client();
        scan_keyspace_regions_upstream(&mut client, self.keyspace_id)
    }

    fn post_clear_via_scheduler(
        &self,
        selector: &str,
        dry_run: bool,
    ) -> (StatusCode, serde_json::Value) {
        let uri = if dry_run {
            format!("/cdc/unsafe_recover/clear?{selector}&dry_run=true")
        } else {
            format!("/cdc/unsafe_recover/clear?{selector}")
        };
        let req = Request::builder()
            .method(Method::POST)
            .uri(uri)
            .body(Body::empty())
            .unwrap();
        let resp = self
            .backup_rt
            .block_on(self.scheduler.handle_http_request(req))
            .unwrap();
        let status = resp.status();
        let body = self.backup_rt.block_on(read_json(resp));
        (status, body)
    }

    fn wait_local_shards_present(&self, region_ids: &[u64]) {
        must_wait_result(
            || {
                let missing = region_ids
                    .iter()
                    .copied()
                    .filter(|region_id| self.rep_kv.get_shard(*region_id).is_none())
                    .collect::<Vec<_>>();
                if missing.is_empty() {
                    Ok(())
                } else {
                    Err(format!("missing downstream shards {:?}", missing))
                }
            },
            WAIT_SECS,
            || format!("wait local shards present {:?}", region_ids),
        );
    }

    fn wait_local_shards_absent(&self, region_ids: &[u64]) {
        must_wait_result(
            || {
                let present = region_ids
                    .iter()
                    .copied()
                    .filter(|region_id| self.rep_kv.get_shard(*region_id).is_some())
                    .collect::<Vec<_>>();
                if present.is_empty() {
                    Ok(())
                } else {
                    Err(format!("unexpected downstream shards {:?}", present))
                }
            },
            WAIT_SECS,
            || format!("wait local shards absent {:?}", region_ids),
        );
    }
}

impl Drop for UnsafeRecoverFixture {
    fn drop(&mut self) {
        self.scheduler.schedule(CdcMsg::Stop);
        if let Some(handle) = self.worker_handle.take() {
            let _ = handle.join();
        }
        self.cluster.stop();
    }
}

#[test]
fn test_replication_worker_unsafe_recover_clear_region_and_dry_run() {
    init_log_for_test();

    // Bootstrap the worker while the whole keyspace is still replayed
    // from the included store group.
    let fixture = UnsafeRecoverFixture::new("test_unsafe_recover_clear_region_");
    let region_ids = fixture.region_ids();
    let target_region_id = region_ids[1];
    let other_region_ids = region_ids
        .iter()
        .copied()
        .filter(|region_id| *region_id != target_region_id)
        .collect::<Vec<_>>();

    // Move only the target region onto the skipped store group so the
    // clear precheck passes for that region but not for the others.
    fixture.move_region_ids_to_group0(&[target_region_id]);
    fixture.wait_local_shards_present(&region_ids);

    // Dry-run the clear request and verify it returns the validated
    // region set without removing any downstream shard.
    let (dry_run_status, dry_run_body) =
        fixture.post_clear_via_scheduler(&format!("region_id={target_region_id}"), true);
    assert_eq!(dry_run_status, StatusCode::OK);
    assert!(dry_run_body["success"].as_bool().unwrap());
    assert!(dry_run_body["dry_run"].as_bool().unwrap());
    assert_eq!(
        dry_run_body["region_ids"],
        serde_json::json!([target_region_id])
    );
    fixture.wait_local_shards_present(&region_ids);

    // Execute the real clear and verify only the requested downstream
    // shard is destroyed.
    let (status, body) =
        fixture.post_clear_via_scheduler(&format!("region_id={target_region_id}"), false);
    assert_eq!(status, StatusCode::OK);
    assert!(body["success"].as_bool().unwrap());
    assert!(!body["dry_run"].as_bool().unwrap());
    assert_eq!(body["region_ids"], serde_json::json!([target_region_id]));

    fixture.wait_local_shards_absent(&[target_region_id]);
    fixture.wait_local_shards_present(&other_region_ids);
}

#[test]
fn test_replication_worker_unsafe_recover_clear_keyspace_atomicity() {
    init_log_for_test();

    // Bootstrap a replicated keyspace with multiple downstream regions.
    let fixture = UnsafeRecoverFixture::new("test_unsafe_recover_clear_keyspace_");
    let region_ids = fixture.region_ids();
    let initially_blocked_region_id = *region_ids.last().unwrap();
    let initially_clearable_region_ids = region_ids[..region_ids.len() - 1].to_vec();

    // Move only part of the keyspace onto the skipped store group so a
    // keyspace-wide clear still has one region blocked by the precheck.
    fixture.move_region_ids_to_group0(&initially_clearable_region_ids);
    fixture.wait_local_shards_present(&region_ids);

    // Verify keyspace clear is all-or-nothing by rejecting the mixed
    // request and leaving every downstream shard intact.
    let (reject_status, reject_body) =
        fixture.post_clear_via_scheduler(&format!("keyspace_id={}", fixture.keyspace_id), false);
    assert_eq!(reject_status, StatusCode::BAD_REQUEST);
    assert!(!reject_body["success"].as_bool().unwrap());
    assert!(!reject_body["dry_run"].as_bool().unwrap());
    assert!(
        reject_body["reason"]
            .as_str()
            .is_some_and(|reason| reason.contains("non-skipped stores")),
        "unexpected body: {:?}",
        reject_body,
    );
    fixture.wait_local_shards_present(&region_ids);

    // Move the last blocked region onto the skipped group and verify
    // the keyspace-wide clear now removes every downstream shard.
    fixture.move_region_ids_to_group0(&[initially_blocked_region_id]);
    let (status, body) =
        fixture.post_clear_via_scheduler(&format!("keyspace_id={}", fixture.keyspace_id), false);
    assert_eq!(status, StatusCode::OK);
    assert!(body["success"].as_bool().unwrap());
    assert!(!body["dry_run"].as_bool().unwrap());
    assert_eq!(body["region_ids"], serde_json::json!(region_ids));

    fixture.wait_local_shards_absent(&region_ids);
}

fn create_keyspace_with_one_table(
    runtime: &tokio::runtime::Runtime,
    cluster: &ServerCluster,
    client: &mut ClusterClient,
    keyspace_name: &str,
) -> (u32, i64) {
    let keyspace_id = cluster.keyspace_manager().new_keyspace_id(1);
    runtime.block_on(cluster.keyspace_manager().create_single_keyspace(
        keyspace_id,
        keyspace_name.to_owned(),
        &CreateKeyspaceOptions {
            table_count: 1,
            schema_enable_ratio: 0.0,
            ..Default::default()
        },
        false,
    ));

    client.split_keyspace(keyspace_id);
    let (start, end) = ApiV2::get_keyspace_range_by_id(keyspace_id);
    if !start.is_empty() {
        cluster.wait_region_replicated(&start, REGION_REPLICA_COUNT);
    }
    if !end.is_empty() {
        cluster.wait_region_replicated(&end, REGION_REPLICA_COUNT);
    }

    let keyspace = cluster
        .keyspace_manager()
        .get_keyspace_meta(keyspace_id)
        .unwrap();
    let tables = keyspace.get_all_available_tables();
    assert_eq!(
        tables.len(),
        1,
        "unexpected tables for keyspace {}",
        keyspace_id
    );
    (keyspace_id, tables[0])
}

fn split_table_rows(
    cluster: &ServerCluster,
    client: &mut ClusterClient,
    keyspace_id: u32,
    table_id: i64,
) {
    for split_idx in [50, 100] {
        let split_key = make_row_key(keyspace_id, table_id, format!("k{split_idx:08}").as_bytes());
        client.split(&split_key);
        cluster.wait_region_replicated(&split_key, REGION_REPLICA_COUNT);
    }
}

fn scan_keyspace_regions_upstream(client: &mut ClusterClient, keyspace_id: u32) -> Vec<RawRegion> {
    let (start, end) = ApiV2::get_keyspace_range_by_id(keyspace_id);
    client.clear_region_cache();

    let mut regions = vec![];
    let first_region = client.get_region_by_key(&start);
    if end.is_empty() || first_region.raw_start.as_slice() < end.as_slice() {
        let scan_start = first_region.raw_end.clone();
        regions.push(first_region);
        if end.is_empty() || scan_start.as_slice() < end.as_slice() {
            regions.extend(client.scan_regions(scan_start.as_slice(), &end).unwrap());
        }
    }
    regions
}

fn assert_regions_on_store_group(regions: &[RawRegion], expected_store_ids: &[u64]) {
    let expected = expected_store_ids.iter().copied().collect::<BTreeSet<_>>();
    for region in regions {
        let actual = region
            .peers
            .iter()
            .filter(|peer| peer.get_role() != kvproto::metapb::PeerRole::Learner)
            .map(|peer| peer.get_store_id())
            .collect::<BTreeSet<_>>();
        assert_eq!(
            actual, expected,
            "region {} on unexpected stores: {:?}",
            region.id, region
        );
    }
}

fn move_regions_to_group(
    cluster: &ServerCluster,
    pd_client: &test_pd_client::TestPdClient,
    regions: &[RawRegion],
    target_store_ids: &[u64],
    leader_store_id: u64,
) {
    for region in regions {
        move_region_to_voter_stores(
            cluster,
            pd_client,
            region.id,
            target_store_ids,
            leader_store_id,
        );
    }
}

fn move_region_ids_to_group(
    cluster: &ServerCluster,
    pd_client: &test_pd_client::TestPdClient,
    region_ids: &[u64],
    target_store_ids: &[u64],
    leader_store_id: u64,
) {
    for &region_id in region_ids {
        move_region_to_voter_stores(
            cluster,
            pd_client,
            region_id,
            target_store_ids,
            leader_store_id,
        );
    }
}

fn region_versions(regions: &[RawRegion]) -> BTreeMap<u64, u64> {
    regions
        .iter()
        .map(|region| (region.id, region.epoch.version))
        .collect()
}

fn load_keyspace_shard_metas_via_scheduler(
    scheduler: &ReplicationScheduler,
    keyspace_id: u32,
) -> std::result::Result<HashMap<u64, ShardMeta>, String> {
    let (cb, rx) = tikv_util::mpsc::paired_callback();
    scheduler.schedule(CdcMsg::LoadKeyspaceShardMetas { keyspace_id, cb });
    rx.recv()
        .map_err(|_| format!("load keyspace {} metas canceled", keyspace_id))?
        .map_err(|err| format!("load keyspace {} metas failed: {:?}", keyspace_id, err))
}

fn wait_keyspace_shard_metas_ready(
    scheduler: &ReplicationScheduler,
    keyspace_id: u32,
    expected_versions: &BTreeMap<u64, u64>,
) {
    must_wait_result(
        || {
            let metas = load_keyspace_shard_metas_via_scheduler(scheduler, keyspace_id)?;
            let actual_versions = metas
                .iter()
                .map(|(&region_id, meta)| (region_id, meta.ver))
                .collect::<BTreeMap<_, _>>();
            let unexpected = actual_versions
                .keys()
                .filter(|region_id| !expected_versions.contains_key(region_id))
                .copied()
                .collect::<Vec<_>>();
            if !unexpected.is_empty() {
                warn!(
                    "ignore unexpected shard metas returned by replication worker";
                    "keyspace" => keyspace_id,
                    "unexpected_regions" => ?unexpected,
                    "actual" => ?actual_versions,
                );
            }

            let filtered_actual_versions = actual_versions
                .iter()
                .filter_map(|(&region_id, &ver)| {
                    expected_versions
                        .contains_key(&region_id)
                        .then_some((region_id, ver))
                })
                .collect::<BTreeMap<_, _>>();
            if filtered_actual_versions == *expected_versions {
                return Ok(());
            }

            let missing = expected_versions
                .iter()
                .filter_map(|(&region_id, &expected_ver)| {
                    (!filtered_actual_versions.contains_key(&region_id))
                        .then_some((region_id, expected_ver))
                })
                .collect::<Vec<_>>();
            let differing = expected_versions
                .iter()
                .filter_map(|(&region_id, &expected_ver)| {
                    let actual_ver = filtered_actual_versions.get(&region_id).copied()?;
                    (actual_ver != expected_ver).then_some((region_id, expected_ver, actual_ver))
                })
                .collect::<Vec<_>>();
            Err(format!(
                "keyspace {} shard metas mismatch after filtering unexpected regions: missing {:?}, unexpected {:?}, differing {:?}, actual {:?}, filtered_actual {:?}",
                keyspace_id,
                missing,
                unexpected,
                differing,
                actual_versions,
                filtered_actual_versions
            ))
        },
        WAIT_SECS,
        || format!("wait keyspace {} shard metas ready", keyspace_id),
    );
}

fn add_keyspace_via_scheduler(
    scheduler: &ReplicationScheduler,
    keyspace_id: u32,
    keyspace_svc: &KeyspaceTestService,
) {
    let (cb, rx) = tikv_util::mpsc::paired_callback();
    scheduler.schedule(CdcMsg::AddKeyspace {
        keyspace_id,
        pd_url: keyspace_svc.pd_url().to_owned(),
        cdc_addr: keyspace_svc.cdc_addr().to_owned(),
        cb,
    });
    rx.recv()
        .unwrap_or_else(|_| panic!("add keyspace {} canceled", keyspace_id))
        .unwrap_or_else(|err| panic!("add keyspace {} failed: {:?}", keyspace_id, err));
}

fn wait_worker_store_registered(keyspace_svc: &KeyspaceTestService, merged_store_id: u64) {
    must_wait_result(
        || {
            let stores = keyspace_svc
                .pd_client_ext()
                .get_all_stores(true)
                .map_err(|err| format!("{err:?}"))?;
            if stores.iter().any(|store| store.get_id() == merged_store_id) {
                Ok(())
            } else {
                Err(format!("store {} not registered yet", merged_store_id))
            }
        },
        WAIT_SECS,
        || {
            format!(
                "wait replication worker store {} registered",
                merged_store_id
            )
        },
    );
}

fn collect_upstream_shard_stats(
    cluster: &ServerCluster,
    regions: &[RawRegion],
) -> std::result::Result<BTreeMap<u64, StableShardStats>, String> {
    let pd_client = cluster.get_pd_client();
    let mut stats = BTreeMap::new();
    for region in regions {
        let (_, leader) = block_on(pd_client.get_region_leader_by_id(region.id))
            .map_err(|err| format!("get region {} leader failed: {:?}", region.id, err))?
            .ok_or_else(|| format!("region {} missing leader", region.id))?;
        let leader_store_id = leader.get_store_id();
        let Some(node_id) = cluster.get_server_node_id(leader_store_id) else {
            return Err(format!(
                "leader store {} for region {} is not running",
                leader_store_id, region.id
            ));
        };
        let Some(shard_stats) = cluster.get_kvengine(node_id).get_shard_stat_opt(region.id) else {
            return Err(format!(
                "upstream shard stats missing for region {} on leader store {}",
                region.id, leader_store_id
            ));
        };
        stats.insert(region.id, shard_stats.into());
    }
    Ok(stats)
}

fn collect_downstream_shard_stats(
    rep_kv: &Engine,
    region_ids: &BTreeSet<u64>,
) -> std::result::Result<BTreeMap<u64, StableShardStats>, String> {
    let mut stats = BTreeMap::new();
    let mut missing = Vec::new();
    for &region_id in region_ids {
        let Some(shard_stats) = rep_kv.get_shard_stat_opt(region_id) else {
            missing.push(region_id);
            continue;
        };
        stats.insert(region_id, shard_stats.into());
    }
    if !missing.is_empty() {
        return Err(format!(
            "downstream shard stats missing for regions {:?}",
            missing
        ));
    }
    Ok(stats)
}

fn assert_shard_stats_eventually_match(
    cluster: &ServerCluster,
    rep_kv: &Engine,
    regions: &[RawRegion],
) {
    let expected_region_ids = regions
        .iter()
        .map(|region| region.id)
        .collect::<BTreeSet<_>>();
    must_wait_result(
        || {
            let upstream = collect_upstream_shard_stats(cluster, regions)?;
            let downstream = collect_downstream_shard_stats(rep_kv, &expected_region_ids)?;
            if upstream != downstream {
                return Err(format!(
                    "shard stats mismatch, upstream: {:?}, downstream: {:?}",
                    upstream, downstream
                ));
            }
            Ok(())
        },
        WAIT_SECS,
        || "wait whole-keyspace shard stats to match".to_owned(),
    );
}

fn take_lightweight_backup(
    runtime: &tokio::runtime::Runtime,
    dfs_config: &kvengine::dfs::DFSConfig,
    pd_client: Arc<dyn PdClient>,
) {
    let backup_worker = backup_worker::BackupWorker::new(
        backup::BackupConfig {
            dfs: dfs_config.clone(),
            skip_keyspace_meta: true,
            backup_delay: ReadableDuration::secs(1),
            ..Default::default()
        },
        pd_client,
        Duration::from_secs(2),
        Duration::from_secs(2),
    );
    runtime.block_on(backup_worker.instant_backup()).unwrap();
}

async fn read_json(resp: http::Response<Body>) -> serde_json::Value {
    let body = hyper::body::to_bytes(resp.into_body()).await.unwrap();
    serde_json::from_slice(&body).unwrap()
}
