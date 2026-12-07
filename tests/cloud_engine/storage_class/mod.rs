// Copyright 2025 PingCAP, Inc.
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

use std::{
    collections::{HashMap, HashSet},
    sync::Mutex,
    time::Duration,
};

use bytes::Bytes;
use hyper::{Body, Request, StatusCode};
use kvengine::{
    self, StorageClassStatusResp,
    table::{BoundedDataSet, DataBound, sstable::BlockCacheType},
    table_id::encode_table_prefix_key,
};
use kvproto::kvrpcpb;
use pd_client::PdClient;
use rstest::rstest;
use schema::{
    generate_storage_class_schema_data_for_test,
    schema::{StorageClass, StorageClassSpec, StorageClassTransitRule},
};
use test_cloud_server::{
    ServerCluster, ServerClusterBuilder,
    client::ClusterClient,
    keyspace::{CreateKeyspaceOptions, make_index_key},
    must_wait,
    oss::prepare_dfs,
    util::{Mutation, get_keyspace_split_keys},
};
use test_pd_client::{PdClientExt, PdWrapper};
use tidb_query_datatype::{codec::table::decode_table_id, expr::EvalContext};
use tikv::config::TikvConfig;
use tikv_util::{
    codec::{bytes::encode_bytes, number::NumberEncoder},
    config::{AbsoluteOrPercentSize, ReadableDuration, ReadableSize},
};

use crate::{
    alloc_node_id, alloc_node_id_vec,
    columnar::{gen_row_key, gen_row_val},
    new_security_config,
};

const SEGMENT_SIZE: i64 = 64;
const FREQ_UPDATE_INTERVAL: Duration = Duration::from_millis(200);

#[rstest]
#[case::ordinary(false)]
#[case::partitioned(true)]
fn test_storage_class_with_schema_manager(#[case] partitioned: bool) {
    let node_id = alloc_node_id();
    let (_temp_dir, mut oss, dfs_config) = prepare_dfs("test_storage_class_with_schema_manager");
    let security_config = new_security_config();
    let pd_wrapper = PdWrapper::new_test(1, &security_config, None);
    let mut cluster = ServerClusterBuilder::new(vec![node_id], |_, conf: &mut TikvConfig| {
        conf.rocksdb.writecf.write_buffer_size = ReadableSize::kb(1);
        conf.rocksdb.writecf.block_size = ReadableSize(512);
        conf.rocksdb.writecf.target_file_size_base = ReadableSize::kb(2);
        conf.coprocessor.region_split_size = ReadableSize::kb(512);
        conf.coprocessor.region_bucket_size = ReadableSize::kb(64);
        conf.storage.block_cache.capacity = Some(ReadableSize::kb(16).into());
        conf.dfs = dfs_config.clone();
        conf.kvengine.ia.segment_size = SEGMENT_SIZE;
        conf.kvengine.ia.freq_update_interval = ReadableDuration(FREQ_UPDATE_INTERVAL);
        conf.kvengine.ia.mem_cap = AbsoluteOrPercentSize::Abs(ReadableSize::kb(64));
        conf.kvengine.ia.disk_cap = AbsoluteOrPercentSize::Abs(ReadableSize::kb(1024));
        conf.kvengine.ia.auto_ia_check_interval = ReadableDuration::millis(100);
        conf.kvengine.block_cache_type = BlockCacheType::Quick;
        conf.security = security_config.clone();
    })
    .pd(pd_wrapper)
    .build();
    cluster.start_schema_manager(alloc_node_id());
    let dfs = cluster.get_dfs().unwrap();
    let keyspace_id = 9;
    let db_id = 5;
    let table_count = 3;
    let table_ids = dfs
        .get_runtime()
        .block_on(create_keyspace_region_without_splitting_table(
            &mut cluster,
            keyspace_id,
            table_count,
        ));
    let kvengine = cluster.get_kvengine(node_id);
    let status_addr = cluster.status_addr(node_id);
    assert!(kvengine.is_ia_enabled());
    let mut client = cluster.new_client();
    let ctx = Mutex::new(EvalContext::default());

    let table_id = table_ids[1];
    let partition_id = partitioned.then_some(table_ids[2]);
    let backend_table_id = partition_id.unwrap_or(table_id);

    let mut tables = None;
    let mut partitions = partition_id.map(|id| vec![id]);

    let table_start_key = encode_table_prefix_key(backend_table_id);
    let table_end_key = encode_table_prefix_key(backend_table_id + 1);
    let table_bound = DataBound::new(table_start_key.as_ref(), table_end_key.as_ref(), false);

    let mut schema_version = 10;
    let mut update_schema = |client: &mut ClusterClient, sc_spec: StorageClassSpec| {
        let kv_pairs = generate_storage_class_schema_data_for_test(
            keyspace_id,
            db_id,
            table_id,
            partition_id,
            partitions.take(),
            schema_version,
            sc_spec,
            &mut tables,
        )
        .unwrap();
        put_kv_pairs(client, kv_pairs);
        schema_version += 1;
    };

    // Init schema data
    update_schema(&mut client, StorageClassSpec::default());

    // Create WriteCF ln files
    client.put_kv(
        0..50,
        |i: usize| gen_row_key(keyspace_id, backend_table_id, i),
        |i: usize| gen_row_val(&ctx, i),
    );
    client.put_kv(
        50..100,
        |i: usize| gen_row_key(keyspace_id, backend_table_id, i),
        |i: usize| gen_row_val(&ctx, i),
    );
    client.verify_data_with_ref_store();
    must_wait(
        || {
            let all_id_vers = kvengine.get_all_shard_id_vers();
            for id_ver in all_id_vers {
                if let Ok(shard) = kvengine.get_shard_with_ver(id_ver.id, id_ver.ver) {
                    let stats = shard.get_stats();
                    if stats.cfs[0].levels[0].num_tables > 0 {
                        return true;
                    }
                }
            }
            false
        },
        10,
        || "failed to get ln files".to_string(),
    );

    // STANDARD maps to the default local storage class.
    must_wait(
        || {
            let status = dfs.get_runtime().block_on(request_storage_class_status(
                &status_addr,
                keyspace_id,
                backend_table_id,
                "STANDARD",
            ));
            status.total > 0 && status.ready == status.total
        },
        10,
        || "storage class status did not become STANDARD".to_string(),
    );

    // Change Local files to IA
    let sc_spec_ia = StorageClassSpec::from(StorageClass::Ia);
    update_schema(&mut client, sc_spec_ia.clone());
    let mut num_ia_files = 0usize;
    must_wait(
        || {
            let all_id_vers = kvengine.get_all_shard_id_vers();
            for id_ver in all_id_vers {
                if let Ok(shard) = kvengine.get_shard_with_ver(id_ver.id, id_ver.ver) {
                    if shard.get_schema_file().is_some()
                        && shard.storage_class_spec_equals(&sc_spec_ia)
                    {
                        assert!(table_bound.contains_bound(shard.range.data_bound()));
                        let (_, sst_ia_file_ids) = shard.get_local_sst_files();
                        assert!(!sst_ia_file_ids.is_empty());
                        num_ia_files = sst_ia_file_ids.len();
                        return true;
                    }
                }
            }
            false
        },
        10,
        || "failed to reload ia file".to_string(),
    );
    must_wait(
        || {
            let status = dfs.get_runtime().block_on(request_storage_class_status(
                &status_addr,
                keyspace_id,
                backend_table_id,
                "IA",
            ));
            status.total > 0 && status.ready == status.total
        },
        10,
        || "storage class status did not become IA".to_string(),
    );
    let ia_status = dfs.get_runtime().block_on(request_storage_class_status(
        &status_addr,
        keyspace_id,
        backend_table_id,
        "IA",
    ));
    assert!(ia_status.total > 0);
    assert_eq!(ia_status.ready, ia_status.total);
    let standard_status = dfs.get_runtime().block_on(request_storage_class_status(
        &status_addr,
        keyspace_id,
        backend_table_id,
        "STANDARD",
    ));
    assert_eq!(standard_status.ready, 0);
    assert_eq!(standard_status.total, ia_status.total);
    let invalid_target_status = dfs
        .get_runtime()
        .block_on(request_storage_class_status_response(
            &status_addr,
            keyspace_id,
            backend_table_id,
            Some("ARCHIVE"),
        ))
        .status();
    assert_eq!(invalid_target_status, StatusCode::BAD_REQUEST);
    let missing_target_status = dfs
        .get_runtime()
        .block_on(request_storage_class_status_response(
            &status_addr,
            keyspace_id,
            backend_table_id,
            None,
        ))
        .status();
    assert_eq!(missing_target_status, StatusCode::BAD_REQUEST);

    must_wait(
        || {
            let (expected_sst_files, expected_sst_ia_files) =
                collect_local_sst_files_by_type(&kvengine);
            let sst_files = dfs
                .get_runtime()
                .block_on(request_files_with_type(&status_addr, "sst"));
            let sst_ia_files = dfs
                .get_runtime()
                .block_on(request_files_with_type(&status_addr, "sst_ia"));
            sst_files.len() == 1
                && sst_files.get("sst") == Some(&expected_sst_files)
                && sst_ia_files.len() == 1
                && sst_ia_files.get("sst_ia") == Some(&expected_sst_ia_files)
        },
        10,
        || "files_with_type does not match engine files".to_string(),
    );
    client.verify_data_with_ref_store();

    // Create incremental IA files
    client.put_kv(
        100..150,
        |i: usize| gen_row_key(keyspace_id, backend_table_id, i),
        |i: usize| gen_row_val(&ctx, i),
    );
    client.put_kv(
        150..200,
        |i: usize| gen_row_key(keyspace_id, backend_table_id, i),
        |i: usize| gen_row_val(&ctx, i),
    );
    // The IA schema can split the original region at the table boundaries.
    let table_region_id = client.get_region_id(&gen_row_key(keyspace_id, backend_table_id, 0));
    cluster.flush_memtable(table_region_id).unwrap();
    assert!(cluster.wait_for_memtable_flushed(table_region_id, Duration::from_secs(10)));
    must_wait(
        || {
            let all_id_vers = kvengine.get_all_shard_id_vers();
            for id_ver in all_id_vers {
                if let Ok(shard) = kvengine.get_shard_with_ver(id_ver.id, id_ver.ver) {
                    if shard.get_schema_file().is_some()
                        && shard.storage_class_spec_equals(&sc_spec_ia)
                    {
                        assert!(table_bound.contains_bound(shard.range.data_bound()));
                        let (_, sst_ia_file_ids) = shard.get_local_sst_files();
                        assert!(!sst_ia_file_ids.is_empty());
                        if sst_ia_file_ids.len() > num_ia_files {
                            return true;
                        }
                    }
                }
            }
            false
        },
        10,
        || "failed to load new ia file".to_string(),
    );
    client.verify_data_with_ref_store();

    // Change IA files to Local files
    update_schema(&mut client, StorageClass::Standard.into());
    must_wait(
        || {
            let all_id_vers = kvengine.get_all_shard_id_vers();
            for id_ver in all_id_vers {
                if let Ok(shard) = kvengine.get_shard_with_ver(id_ver.id, id_ver.ver) {
                    if id_ver.id == table_region_id
                        && (shard.is_compacting() || shard.has_compaction_priority())
                    {
                        return false;
                    }
                    // Empty property values also represent the default tier.
                    if shard.get_storage_class_spec() != StorageClassSpec::default() {
                        return false;
                    }
                    let (_, sst_ia_file_ids) = shard.get_local_sst_files();
                    assert!(sst_ia_file_ids.is_empty());
                }
            }
            true
        },
        10,
        || "failed to reload local files or restore the default storage class".to_string(),
    );
    must_wait(
        || {
            let status = dfs.get_runtime().block_on(request_storage_class_status(
                &status_addr,
                keyspace_id,
                backend_table_id,
                "STANDARD",
            ));
            status.total > 0 && status.ready == status.total
        },
        10,
        || "storage class status did not become STANDARD".to_string(),
    );
    let standard_status = dfs.get_runtime().block_on(request_storage_class_status(
        &status_addr,
        keyspace_id,
        backend_table_id,
        "STANDARD",
    ));
    assert!(standard_status.total > 0);
    assert_eq!(standard_status.ready, standard_status.total);
    client.verify_data_with_ref_store();

    // Change to auto IA (unspecified -> IA)
    {
        let sc_spec_auto = StorageClassSpec {
            default_tier: StorageClass::Unspecified,
            transit_rules: vec![StorageClassTransitRule {
                tier: StorageClass::Ia,
                transit_after: Duration::from_secs(1),
            }],
        };
        update_schema(&mut client, sc_spec_auto.clone());
        must_wait(
            || {
                let all_id_vers = kvengine.get_all_shard_id_vers();
                for id_ver in all_id_vers {
                    if let Ok(shard) = kvengine.get_shard_with_ver(id_ver.id, id_ver.ver) {
                        if shard.get_schema_file().is_some()
                            && shard.storage_class_spec_equals(&sc_spec_auto)
                        {
                            assert!(table_bound.contains_bound(shard.range.data_bound()));
                            return true;
                        }
                    }
                }
                false
            },
            10,
            || "failed to update schema to auto IA".to_string(),
        );
        must_wait(
            || {
                let status = dfs.get_runtime().block_on(request_storage_class_status(
                    &status_addr,
                    keyspace_id,
                    backend_table_id,
                    "STANDARD",
                ));
                status.total > 0 && status.ready == status.total
            },
            10,
            || "storage class status did not become STANDARD with transition rules".to_string(),
        );
        client.verify_data_with_ref_store();
    }
    let (_, auto_ia_file_ids_origin) = collect_local_sst_files_by_type(&kvengine);

    // Verify unspecified -> IA.
    {
        client.put_kv(
            200..300,
            |i: usize| gen_row_key(keyspace_id, backend_table_id, i),
            |i: usize| gen_row_val(&ctx, i),
        );
        cluster.flush_memtable(table_region_id).unwrap();
        assert!(cluster.wait_for_memtable_flushed(table_region_id, Duration::from_secs(10)));
        must_wait(
            || {
                let (_, auto_ia_file_ids) = collect_local_sst_files_by_type(&kvengine);
                !auto_ia_file_ids.is_subset(&auto_ia_file_ids_origin)
            },
            10,
            || "wait for new IA file timeout".to_string(),
        );
        client.verify_data_with_ref_store();
    }

    cluster.stop();
    oss.shutdown();
}

#[test]
fn test_ia_sticky_leader_returns_after_restart_and_eviction() {
    use kvengine::{context::IaCtx, ia::types::FileSegmentData};
    use rfstore::store::preferred_ia_leader;
    use test_pd_client::TestPdControlServer;

    const RETURN_DELAY: Duration = Duration::from_secs(2);
    let past_delay = RETURN_DELAY + Duration::from_millis(500);

    let nodes = alloc_node_id_vec(3);
    let (_dir, mut oss, dfs_config) = prepare_dfs("ia_sticky_leader");
    let security = new_security_config();
    let pd_wrapper = PdWrapper::new_test(1, &security, None);
    let pd = pd_wrapper.test_client().unwrap();
    let rt = tokio::runtime::Runtime::new().unwrap();
    let server = TestPdControlServer::start(&rt, pd.clone(), |_| None);
    pd.set_http_endpoint(server.endpoint().to_owned());
    let mut cluster = ServerClusterBuilder::new(nodes.clone(), |_, conf: &mut TikvConfig| {
        conf.rocksdb.writecf.write_buffer_size = ReadableSize::kb(1);
        conf.dfs = dfs_config.clone();
        conf.security = security.clone();
        conf.kvengine.ia.mem_cap = AbsoluteOrPercentSize::Abs(ReadableSize(0));
        conf.raft_store.maintenance_tick_interval = ReadableDuration::millis(100);
        conf.raft_store.pd_store_heartbeat_tick_interval = ReadableDuration::millis(100);
        conf.raft_store.pd_heartbeat_tick_interval = ReadableDuration::millis(100);
        conf.raft_store.enable_ia_sticky_leader = true;
        conf.raft_store.ia_sticky_leader_return_delay = ReadableDuration(RETURN_DELAY);
    })
    .pd(pd_wrapper)
    .build();
    cluster.wait_region_replicated(&[], nodes.len());
    cluster.start_schema_manager(alloc_node_id());
    let dfs = cluster.get_dfs().unwrap();
    let keyspace = 9;
    let table = dfs
        .get_runtime()
        .block_on(create_keyspace_region_without_splitting_table(
            &mut cluster,
            keyspace,
            1,
        ))[0];
    let key = gen_row_key(keyspace, table, 0);
    cluster.wait_region_replicated(&key, nodes.len());
    pd.disable_default_operator();
    let mut client = cluster.new_client();
    let ctx = Mutex::new(EvalContext::default());
    let ts = client.put_kv(
        0..100,
        |i| gen_row_key(keyspace, table, i),
        |i| gen_row_val(&ctx, i),
    );
    let region = pd.get_region(&encode_bytes(&key)).unwrap().id;
    cluster.flush_memtable(region).unwrap();
    assert!(cluster.wait_for_memtable_flushed(region, Duration::from_secs(10)));
    let schema = generate_storage_class_schema_data_for_test(
        keyspace,
        5,
        table,
        None,
        None,
        10,
        StorageClassSpec::from(StorageClass::Ia),
        &mut None,
    )
    .unwrap();
    put_kv_pairs(&mut client, schema);
    must_wait(
        || {
            let region = pd.get_region(&encode_bytes(&key)).unwrap().id;
            nodes.iter().all(|n| {
                cluster
                    .get_kvengine(*n)
                    .get_shard(region)
                    .is_some_and(|s| s.get_storage_class_spec().must_be_ia())
            })
        },
        20,
        || "IA policy did not reach every replica".into(),
    );
    let region = pd.get_region(&encode_bytes(&key)).unwrap().id;
    cluster.request_major_compaction(
        test_cloud_server::MajorCompactionTarget::Region(region),
        false,
        Duration::from_secs(20),
    );
    must_wait(
        || {
            nodes.iter().all(|n| {
                cluster
                    .get_kvengine(*n)
                    .get_shard(region)
                    .is_some_and(|s| !s.get_local_sst_files().1.is_empty())
            })
        },
        20,
        || "no IA SST after compaction".into(),
    );
    let home = preferred_ia_leader(&pd.get_region(&encode_bytes(&key)).unwrap())
        .unwrap()
        .clone();
    assert!(cluster.wait_leader(region, home.clone(), Duration::from_secs(20)));
    let home_node = cluster.get_server_node_id(home.store_id).unwrap();
    let other = cluster.get_other_peer(region).unwrap();
    let value = gen_row_val(&ctx, 0);
    assert_eq!(
        client.get_key_version(&key, ts.into_inner()).unwrap(),
        Some(value.clone())
    );
    let disk_segments = |cluster: &ServerCluster| {
        let engine = cluster.get_kvengine(home_node);
        let files = engine.get_shard(region).unwrap().get_local_sst_files().1;
        let IaCtx::Enabled(mgr, _) = engine.ia_ctx() else {
            panic!("IA disabled")
        };
        rt.block_on(mgr.get_local_segments())
            .into_iter()
            .filter_map(|(id, data, _)| {
                (files.contains(&id.file_id) && matches!(data, FileSegmentData::InStore))
                    .then_some(id)
            })
            .collect::<HashSet<_>>()
    };
    must_wait(
        || !disk_segments(&cluster).is_empty(),
        10,
        || "no IA SST segment cached on disk".into(),
    );
    let warm = disk_segments(&cluster);

    // Evacuate the preferred Store and reopen the same disk under active eviction.
    pd.set_evict_leader(home.store_id, true);
    cluster.transfer_leader(region, other.clone());
    cluster.stop_node(home_node);
    client.put_kv(
        100..101,
        |i| gen_row_key(keyspace, table, i),
        |i| gen_row_val(&ctx, i),
    );
    assert_eq!(
        client.get_key_version(&key, ts.into_inner()).unwrap(),
        Some(value.clone())
    );
    cluster.start_node(home_node, |_, _| {});
    must_wait(
        || warm.is_subset(&disk_segments(&cluster)),
        10,
        || "IA disk segments were lost on restart".into(),
    );
    std::thread::sleep(past_delay);
    assert_eq!(cluster.leader_of_region(region), Some(other.clone()));
    pd.set_evict_leader(home.store_id, false);
    assert!(cluster.wait_leader(region, home.clone(), Duration::from_secs(20)));

    // A cold read would need the unavailable object store.
    oss.set_fail_all(true);
    assert_eq!(
        client.get_key_version(&key, ts.into_inner()).unwrap(),
        Some(value.clone())
    );
    oss.set_fail_all(false);
    for n in nodes.iter().copied().filter(|n| *n != home_node) {
        cluster.stop_node(n);
        cluster.start_node(n, |_, _| {});
        cluster.wait_region_replicated(&key, nodes.len());
        assert_eq!(cluster.leader_of_region(region), Some(home.clone()));
    }

    // PD moves the leader immediately. The new leader must stay for at least
    // the grace period before it can send the Region back.
    let list_requests = pd.label_rule_list_requests();
    let transfer_started = std::time::Instant::now();
    cluster.transfer_leader(region, other.clone());
    let term = pd.get_region_last_report_term(region).unwrap();
    loop {
        let leader = cluster.leader_of_region(region);
        let reported_term = pd.get_region_last_report_term(region);
        if transfer_started.elapsed() >= RETURN_DELAY {
            break;
        }
        assert_eq!(leader.as_ref(), Some(&other));
        assert_eq!(reported_term, Some(term));
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(cluster.wait_leader(region, home.clone(), Duration::from_secs(20)));
    assert!(pd.get_region_last_report_term(region).unwrap() > term);
    assert_eq!(pd.label_rule_list_requests(), list_requests);

    let assert_pd_transfer_holds = |cluster: &ServerCluster, id, target: &kvproto::metapb::Peer| {
        cluster.transfer_leader(id, target.clone());
        let term = pd.get_region_last_report_term(id);
        std::thread::sleep(past_delay);
        assert_eq!(cluster.leader_of_region(id).as_ref(), Some(target));
        assert_eq!(pd.get_region_last_report_term(id), term);
    };

    // Evicting a third Store still allows a transfer between two healthy Stores.
    let third = nodes
        .iter()
        .map(|n| cluster.get_store_id(*n))
        .find(|id| *id != home.store_id && *id != other.store_id)
        .unwrap();
    pd.set_evict_leader(third, true);
    cluster.transfer_leader(region, other.clone());
    assert!(cluster.wait_leader(region, home.clone(), Duration::from_secs(20)));

    // Add the preferred Store to the eviction list, then replace the third
    // Store with the serving Store. Home remains ineligible throughout.
    pd.set_evict_leader(home.store_id, true);
    assert_pd_transfer_holds(&cluster, region, &other);
    pd.set_evict_leader(other.store_id, true);
    pd.set_evict_leader(third, false);
    let term = pd.get_region_last_report_term(region);
    std::thread::sleep(past_delay);
    assert_eq!(cluster.leader_of_region(region), Some(other.clone()));
    assert_eq!(pd.get_region_last_report_term(region), term);

    // Once home can receive leaders, the evicted source can transfer out.
    pd.set_evict_leader(home.store_id, false);
    assert!(cluster.wait_leader(region, home.clone(), Duration::from_secs(20)));
    pd.set_evict_leader(other.store_id, false);

    // Monolithic PD persists slow-node evictions even when its HTTP
    // scheduler-config endpoint is absent. Healthy Stores can still return.
    pd.set_slow_store_evictions(&[third]);
    cluster.transfer_leader(region, other.clone());
    assert!(cluster.wait_leader(region, home.clone(), Duration::from_secs(20)));
    pd.set_slow_store_evictions(&[home.store_id]);
    assert_pd_transfer_holds(&cluster, region, &other);
    pd.set_slow_store_evictions(&[other.store_id]);
    assert!(cluster.wait_leader(region, home.clone(), Duration::from_secs(20)));
    pd.set_slow_store_evictions(&[]);

    // A keyspace-wide BR fence blocks returns until the guard is cleared.
    let bounds = get_keyspace_split_keys(keyspace);
    let mut rule = pd_client::pd_control::LabelRule {
        id: "ia-sticky-leader-restore".into(),
        rule_type: "key-range".into(),
        data: vec![pd_client::pd_control::KeyRangeRule {
            start_key: hex::encode(&bounds[0]),
            end_key: hex::encode(&bounds[1]),
        }],
        labels: vec![pd_client::pd_control::RegionLabel {
            key: "schedule".into(),
            value: "deny".into(),
            ttl: "1m".into(),
        }],
    };
    let list_requests = pd.label_rule_list_requests();
    pd.set_region_label_rule(&rule).unwrap();
    assert_pd_transfer_holds(&cluster, region, &other);
    must_wait(
        || pd.label_rule_list_requests() > list_requests,
        10,
        || "the keyspace-wide scheduling rule was never checked".into(),
    );
    let cleared_rule = pd_client::pd_control::LabelRule {
        id: rule.id.clone(),
        ..Default::default()
    };
    pd.set_region_label_rule(&cleared_rule).unwrap();
    assert!(cluster.wait_leader(region, home.clone(), Duration::from_secs(20)));

    // Lose the serving leader without installing an evict operator. The
    // other two voters must elect and serve writes while home is offline.
    cluster.stop_node_force(home_node, true);
    must_wait(
        || cluster.leader_of_region(region).is_some_and(|p| p != home),
        30,
        || "no replacement elected".into(),
    );
    client.put_kv(
        101..102,
        |i| gen_row_key(keyspace, table, i),
        |i| gen_row_val(&ctx, i),
    );
    assert_eq!(
        client.get_key_version(&key, ts.into_inner()).unwrap(),
        Some(value)
    );
    // A voter that has not enabled the cache-aware protocol cannot accept
    // an elective return. An explicit PD transfer to it must still work.
    cluster.start_node(home_node, |_, conf| {
        conf.raft_store.enable_ia_sticky_leader = false
    });
    cluster.wait_region_replicated(&key, nodes.len());
    std::thread::sleep(past_delay);
    assert_ne!(cluster.leader_of_region(region), Some(home.clone()));
    cluster.transfer_leader(region, home.clone());
    cluster.stop_node_force(home_node, true);
    cluster.start_node(home_node, |_, conf| {
        conf.raft_store.enable_ia_sticky_leader = true
    });
    assert!(cluster.wait_leader(region, home.clone(), Duration::from_secs(20)));

    pd.set_evict_leader(home.store_id, true);
    cluster.transfer_leader(region, other);
    let split_key = gen_row_key(keyspace, table, 50);
    client.split(&split_key);
    cluster.wait_keys_split(&key, &split_key);
    let children = [
        pd.get_region(&encode_bytes(&key)).unwrap(),
        pd.get_region(&encode_bytes(&split_key)).unwrap(),
    ];
    assert_ne!(children[0].id, children[1].id);
    pd.set_evict_leader(home.store_id, false);
    must_wait(
        || {
            children
                .iter()
                .all(|r| cluster.leader_of_region(r.id).as_ref() == preferred_ia_leader(r))
        },
        20,
        || "split children did not reach their own preferred voters".into(),
    );

    // A label covering only one child triggers rule inspection without
    // installing a keyspace-wide denial. Both children can still return.
    rule.data[0].start_key = hex::encode(children[0].get_start_key());
    rule.data[0].end_key = hex::encode(children[0].get_end_key());
    let list_requests = pd.label_rule_list_requests();
    pd.set_region_label_rule(&rule).unwrap();
    for child in &children {
        let away = cluster.get_other_peer(child.id).unwrap();
        cluster.transfer_leader(child.id, away);
        let preferred = preferred_ia_leader(child).unwrap().clone();
        assert!(cluster.wait_leader(child.id, preferred, Duration::from_secs(20)));
    }
    assert!(pd.label_rule_list_requests() > list_requests);
    pd.set_region_label_rule(&cleared_rule).unwrap();

    // PD transfers away and removes the preferred voter during the grace
    // period. The leader must recompute the preference among the two survivors.
    let mut child = children[0].clone();
    let old_store = preferred_ia_leader(&child).unwrap().store_id;
    let old_home = tikv_util::store::remove_peer(&mut child, old_store).unwrap();
    let new_home = preferred_ia_leader(&child).unwrap();
    let interim = child
        .get_peers()
        .iter()
        .find(|p| p.id != new_home.id)
        .unwrap();
    cluster.transfer_leader(child.id, interim.clone());
    pd.must_remove_peer(child.id, old_home);
    assert!(cluster.wait_leader(child.id, new_home.clone(), Duration::from_secs(20)));

    // Losing the scheduler API must suppress elective returns while PD
    // heartbeat transfers keep working.
    drop(server);
    assert_pd_transfer_holds(&cluster, child.id, interim);

    cluster.stop();
    oss.shutdown();
}

#[test]
fn test_storage_class_status_reports_all_replicas_after_follower_restart() {
    let node_ids = alloc_node_id_vec(3);
    let (_temp_dir, mut oss, dfs_config) = prepare_dfs("test_storage_class_status_all_replicas");
    let security_config = new_security_config();
    let pd_wrapper = PdWrapper::new_test(1, &security_config, None);
    let mut cluster = ServerClusterBuilder::new(node_ids.clone(), |_, conf: &mut TikvConfig| {
        conf.rocksdb.writecf.write_buffer_size = ReadableSize::kb(1);
        conf.dfs = dfs_config.clone();
        conf.security = security_config.clone();
    })
    .pd(pd_wrapper)
    .build();
    cluster.wait_region_replicated(&[], node_ids.len());
    cluster.start_schema_manager(alloc_node_id());
    let dfs = cluster.get_dfs().unwrap();
    let keyspace_id = 9;
    let table_ids = dfs
        .get_runtime()
        .block_on(create_keyspace_region_without_splitting_table(
            &mut cluster,
            keyspace_id,
            1,
        ));
    let table_id = table_ids[0];
    let table_key = gen_row_key(keyspace_id, table_id, 0);
    cluster.wait_region_replicated(&table_key, node_ids.len());
    cluster.get_pd_client().disable_default_operator();

    // Persist table data before changing its storage class on all replicas.
    let mut client = cluster.new_client();
    let ctx = Mutex::new(EvalContext::default());
    client.put_kv(
        0..100,
        |i: usize| gen_row_key(keyspace_id, table_id, i),
        |i: usize| gen_row_val(&ctx, i),
    );
    let region_id = client.get_region_id(&table_key);
    cluster.flush_memtable(region_id).unwrap();
    assert!(cluster.wait_for_memtable_flushed(region_id, Duration::from_secs(10)));

    let wait_for_all_replicas = |cluster: &ServerCluster, target: &str| {
        must_wait(
            || {
                node_ids.iter().all(|&node_id| {
                    let status = dfs.get_runtime().block_on(request_storage_class_status(
                        &cluster.status_addr(node_id),
                        keyspace_id,
                        table_id,
                        target,
                    ));
                    status.total > 0 && status.ready == status.total
                })
            },
            10,
            || format!("storage class status did not become {target} on all replicas"),
        );
    };

    // Drive the real schema worker and check each store's HTTP response.
    let mut tables = None;
    for (schema_version, spec, target) in [
        (10, StorageClassSpec::from(StorageClass::Ia), "IA"),
        (
            11,
            StorageClassSpec::from(StorageClass::Standard),
            "STANDARD",
        ),
    ] {
        let kv_pairs = generate_storage_class_schema_data_for_test(
            keyspace_id,
            5,
            table_id,
            None,
            None,
            schema_version,
            spec,
            &mut tables,
        )
        .unwrap();
        put_kv_pairs(&mut client, kv_pairs);
        wait_for_all_replicas(&cluster, target);
    }

    // Restart a follower and verify readiness without making it the leader.
    let region_id = client.get_region_id(&table_key);
    let leader = cluster.leader_of_region(region_id).unwrap();
    let follower_node_id = node_ids
        .iter()
        .copied()
        .find(|&node_id| cluster.get_store_id(node_id) != leader.get_store_id())
        .unwrap();
    cluster.stop_node(follower_node_id);
    cluster.start_node(follower_node_id, |_, _| {});
    cluster.wait_region_replicated(&table_key, node_ids.len());
    wait_for_all_replicas(&cluster, "STANDARD");
    client.verify_data_with_ref_store();

    cluster.stop();
    oss.shutdown();
}

#[rstest]
#[case::partitioned(true)]
fn test_region_split_and_merge_with_storage_class(#[case] partitioned: bool) {
    let node_id = alloc_node_id();
    let (_temp_dir, mut oss, dfs_config) =
        prepare_dfs("test_region_split_and_merge_with_storage_class");
    let security_config = new_security_config();
    let pd_wrapper = PdWrapper::new_test(1, &security_config, None);
    let mut cluster = ServerClusterBuilder::new(vec![node_id], |_, conf: &mut TikvConfig| {
        conf.rocksdb.writecf.write_buffer_size = ReadableSize::kb(1);
        conf.rocksdb.writecf.block_size = ReadableSize(512);
        conf.rocksdb.writecf.target_file_size_base = ReadableSize::kb(2);
        conf.coprocessor.region_split_size = ReadableSize::kb(512);
        conf.coprocessor.region_bucket_size = ReadableSize::kb(64);
        conf.storage.block_cache.capacity = Some(ReadableSize::kb(16).into());
        conf.dfs = dfs_config.clone();
        conf.kvengine.ia.segment_size = SEGMENT_SIZE;
        conf.kvengine.ia.freq_update_interval = ReadableDuration(FREQ_UPDATE_INTERVAL);
        conf.kvengine.ia.mem_cap = AbsoluteOrPercentSize::Abs(ReadableSize::kb(64));
        conf.kvengine.ia.disk_cap = AbsoluteOrPercentSize::Abs(ReadableSize::kb(1024));
        conf.kvengine.block_cache_type = BlockCacheType::Quick;
        conf.security = security_config.clone();
    })
    .pd(pd_wrapper)
    .build();
    cluster.start_schema_manager(alloc_node_id());
    let dfs = cluster.get_dfs().unwrap();
    let keyspace_id = 9;
    let db_id = 5;
    let table_count = 4;
    let mut table_ids = dfs
        .get_runtime()
        .block_on(create_keyspace_region_without_splitting_table(
            &mut cluster,
            keyspace_id,
            table_count,
        ));
    table_ids.sort();
    let kvengine = cluster.get_kvengine(node_id);
    assert!(kvengine.is_ia_enabled());
    let mut client = cluster.new_client();
    let pd_client = cluster.get_pd_client();
    let ctx = Mutex::new(EvalContext::default());

    let mut tables = None;
    let mut partitions = partitioned.then(|| table_ids.clone());
    let mut schema_version = 10;
    let mut update_schema =
        |client: &mut ClusterClient, sc_spec: StorageClassSpec, backend_table_id: i64| {
            let (table_id, partition_id) = if partitioned {
                (65535, Some(backend_table_id))
            } else {
                (backend_table_id, None)
            };
            let kv_pairs = generate_storage_class_schema_data_for_test(
                keyspace_id,
                db_id,
                table_id,
                partition_id,
                partitions.take(),
                schema_version,
                sc_spec,
                &mut tables,
            )
            .unwrap();
            put_kv_pairs(client, kv_pairs);
            schema_version += 1;
        };

    let check_ia_shard_range = |range: DataBound<'_>| {
        let shard_inner_start = range.lower_bound.to_vec();
        let shard_table_id = decode_table_id(&shard_inner_start).unwrap();
        let table_start_key = encode_table_prefix_key(shard_table_id);
        let table_end_key = encode_table_prefix_key(shard_table_id + 1);
        let table_bound = DataBound::new(table_start_key.as_ref(), table_end_key.as_ref(), false);
        assert!(table_bound.contains_bound(range));
    };

    // Init schema data
    for &table_id in &table_ids {
        update_schema(&mut client, StorageClassSpec::default(), table_id);
    }

    // Write data for all tables
    for &table_id in &table_ids {
        client.put_kv(
            0..50,
            |i: usize| gen_row_key(keyspace_id, table_id, i),
            |i: usize| gen_row_val(&ctx, i),
        );
        client.put_kv(
            50..100,
            |i: usize| gen_row_key(keyspace_id, table_id, i),
            |i: usize| gen_row_val(&ctx, i),
        );
        client.verify_data_with_ref_store();
    }

    // Keep both different-tier and same-tier table boundaries in the matrix.
    // ( t0 Local / t1 IA / t2 IA / t3 Local )
    let ia_table_indexes = [1, 2];
    let mut last_table_id = None;
    let mut table_start_keys = Vec::with_capacity(table_ids.len());
    for &table_id in &table_ids {
        if let Some(last_table_id) = last_table_id {
            assert_eq!(last_table_id + 1, table_id);
        }
        last_table_id = Some(table_id);
        table_start_keys.push(gen_row_key(keyspace_id, table_id, 0))
    }
    let mut ia_file_tables = Vec::with_capacity(ia_table_indexes.len());
    let mut ia_table_start_keys = Vec::with_capacity(ia_table_indexes.len());
    for &ia_table_idx in &ia_table_indexes {
        ia_file_tables.push(table_ids[ia_table_idx]);
        ia_table_start_keys.push(&table_start_keys[ia_table_idx]);
    }
    let sc_spec_ia = StorageClassSpec::from(StorageClass::Ia);
    for &table_id in &ia_file_tables {
        update_schema(&mut client, sc_spec_ia.clone(), table_id);
    }
    must_wait(
        || {
            let mut shard_with_ia_count = 0;
            for &id_ver in &kvengine.get_all_shard_id_vers() {
                let shard = kvengine.get_shard(id_ver.id).unwrap();
                if shard.get_schema_file().is_some() && shard.storage_class_spec_equals(&sc_spec_ia)
                {
                    check_ia_shard_range(shard.range.data_bound());
                    let (_, sst_ia_file_ids) = shard.get_local_sst_files();
                    if sst_ia_file_ids.is_empty() {
                        return false;
                    }
                    shard_with_ia_count += 1;
                }
            }
            shard_with_ia_count == ia_file_tables.len()
        },
        20,
        || "failed to wait storage class ia".to_string(),
    );
    client.verify_data_with_ref_store();

    // Test regions that cannot be merged
    // ( t0 Local / t1 IA / t2 IA / t3 Local )
    // None of the two adjacent tables can be merged.
    let regions_count = pd_client.get_regions_number();
    for idx in 0..table_ids.len() - 1 {
        client.try_merge(&table_start_keys[idx], &table_start_keys[idx + 1]);
    }
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(pd_client.get_regions_number(), regions_count);
    for &table_start in &ia_table_start_keys {
        let shard_id = pd_client
            .get_region(&encode_bytes(table_start))
            .unwrap()
            .get_id();
        let shard = kvengine.get_shard(shard_id).unwrap();
        assert!(shard.get_schema_file().is_some() && shard.storage_class_spec_equals(&sc_spec_ia));
        check_ia_shard_range(shard.range.data_bound());
        let (_, sst_ia_file_ids) = shard.get_local_sst_files();
        assert!(!sst_ia_file_ids.is_empty());
    }
    client.verify_data_with_ref_store();

    // Split IA region
    let mut split_keys = Vec::with_capacity(ia_file_tables.len());
    for &table_id in &ia_file_tables {
        let regions_count = pd_client.get_regions_number();
        let split_key = gen_row_key(keyspace_id, table_id, 100);
        client.split(&split_key);
        split_keys.push(split_key);
        cluster.wait_pd_region_count(regions_count + 1);
        client.verify_data_with_ref_store();
    }

    // Create IA files for new IA regions
    for &table_id in &ia_file_tables {
        client.put_kv(
            100..150,
            |i: usize| gen_row_key(keyspace_id, table_id, i),
            |i: usize| gen_row_val(&ctx, i),
        );
        client.put_kv(
            150..200,
            |i: usize| gen_row_key(keyspace_id, table_id, i),
            |i: usize| gen_row_val(&ctx, i),
        );
    }
    must_wait(
        || {
            let all_id_vers = kvengine.get_all_shard_id_vers();
            let mut shard_with_ia_count = 0;
            for id_ver in all_id_vers {
                if let Ok(shard) = kvengine.get_shard_with_ver(id_ver.id, id_ver.ver) {
                    if shard.get_schema_file().is_some()
                        && shard.storage_class_spec_equals(&sc_spec_ia)
                    {
                        check_ia_shard_range(shard.range.data_bound());
                        let (_, sst_ia_file_ids) = shard.get_local_sst_files();
                        if sst_ia_file_ids.is_empty() {
                            return false;
                        }
                        shard_with_ia_count += 1;
                    }
                }
            }
            shard_with_ia_count == ia_file_tables.len() * 2
        },
        10,
        || "failed to load new ia file for new ia region".to_string(),
    );
    client.verify_data_with_ref_store();

    // Merge two adjacent IA regions of the same table.
    for idx in 0..ia_file_tables.len() {
        let table_id = ia_file_tables[idx];
        let split_key = &split_keys[idx];
        let regions_count = pd_client.get_regions_number();
        client.try_merge(&gen_row_key(keyspace_id, table_id, 0), split_key);
        cluster.wait_pd_region_count(regions_count - 1);
    }
    must_wait(
        || {
            let all_id_vers = kvengine.get_all_shard_id_vers();
            let mut shard_with_ia_count = 0;
            for id_ver in all_id_vers {
                if let Ok(shard) = kvengine.get_shard_with_ver(id_ver.id, id_ver.ver) {
                    if shard.get_schema_file().is_some()
                        && shard.storage_class_spec_equals(&sc_spec_ia)
                    {
                        check_ia_shard_range(shard.range.data_bound());
                        let (_, sst_ia_file_ids) = shard.get_local_sst_files();
                        if sst_ia_file_ids.is_empty() {
                            return false;
                        }
                        shard_with_ia_count += 1;
                    }
                }
            }
            shard_with_ia_count == ia_file_tables.len()
        },
        10,
        || "failed to merge two adjacent IA regions of the same table".to_string(),
    );
    client.verify_data_with_ref_store();

    cluster.stop();
    oss.shutdown();
}

#[test]
fn test_global_index_storage_class_follows_table_level_with_schema_manager() {
    let node_id = alloc_node_id();
    let (_temp_dir, mut oss, dfs_config) =
        prepare_dfs("test_global_index_storage_class_follows_table_level_with_schema_manager");
    let security_config = new_security_config();
    let pd_wrapper = PdWrapper::new_test(1, &security_config, None);
    let mut cluster = ServerClusterBuilder::new(vec![node_id], |_, conf: &mut TikvConfig| {
        conf.rocksdb.writecf.write_buffer_size = ReadableSize::kb(1);
        conf.rocksdb.writecf.block_size = ReadableSize(512);
        conf.rocksdb.writecf.target_file_size_base = ReadableSize::kb(2);
        conf.coprocessor.region_split_size = ReadableSize::kb(512);
        conf.coprocessor.region_bucket_size = ReadableSize::kb(64);
        conf.storage.block_cache.capacity = Some(ReadableSize::kb(16).into());
        conf.dfs = dfs_config.clone();
        conf.kvengine.ia.segment_size = SEGMENT_SIZE;
        conf.kvengine.ia.freq_update_interval = ReadableDuration(FREQ_UPDATE_INTERVAL);
        conf.kvengine.ia.mem_cap = AbsoluteOrPercentSize::Abs(ReadableSize::kb(64));
        conf.kvengine.ia.disk_cap = AbsoluteOrPercentSize::Abs(ReadableSize::kb(1024));
        conf.kvengine.block_cache_type = BlockCacheType::Quick;
        conf.security = security_config.clone();
    })
    .pd(pd_wrapper)
    .build();
    cluster.start_schema_manager(alloc_node_id());
    let dfs = cluster.get_dfs().unwrap();
    let keyspace_id = 9;
    let db_id = 5;
    let mut table_ids = dfs
        .get_runtime()
        .block_on(create_keyspace_region_without_splitting_table(
            &mut cluster,
            keyspace_id,
            2,
        ));
    table_ids.sort();
    assert_eq!(table_ids.len(), 2);
    // Table IDs are allocated from a process-global test allocator and may not
    // be adjacent when this test runs with other cloud_engine tests.
    let partition_id = table_ids[0];
    let parent_table_id = table_ids[1];

    let kvengine = cluster.get_kvengine(node_id);
    assert!(kvengine.is_ia_enabled());
    let mut client = cluster.new_client();
    let pd_client = cluster.get_pd_client();
    let ctx = Mutex::new(EvalContext::default());

    let mut tables = None;
    let mut partitions = Some(vec![partition_id]);
    let mut schema_version = 10;
    let mut update_schema = |client: &mut ClusterClient, sc_spec: StorageClassSpec| {
        let kv_pairs = generate_storage_class_schema_data_for_test(
            keyspace_id,
            db_id,
            parent_table_id,
            None,
            partitions.take(),
            schema_version,
            sc_spec,
            &mut tables,
        )
        .unwrap();
        put_kv_pairs(client, kv_pairs);
        schema_version += 1;
    };

    update_schema(&mut client, StorageClassSpec::default());

    // Parent table ID is used by global index data; partition ID is used by row
    // data.
    client.put_kv(
        0..100,
        |i: usize| gen_global_index_key(keyspace_id, parent_table_id, i),
        |i: usize| gen_row_val(&ctx, i),
    );
    client.put_kv(
        0..100,
        |i: usize| gen_row_key(keyspace_id, partition_id, i),
        |i: usize| gen_row_val(&ctx, i),
    );
    client.verify_data_with_ref_store();
    must_wait(
        || {
            kvengine
                .get_all_shard_id_vers()
                .into_iter()
                .filter_map(|id_ver| kvengine.get_shard_with_ver(id_ver.id, id_ver.ver).ok())
                .any(|shard| shard.get_stats().cfs[0].levels[0].num_tables > 0)
        },
        10,
        || "failed to get ln files for global index storage class test".to_string(),
    );

    let sc_spec_ia = StorageClassSpec::from(StorageClass::Ia);
    update_schema(&mut client, sc_spec_ia.clone());

    let parent_start_key = encode_table_prefix_key(parent_table_id);
    let parent_end_key = encode_table_prefix_key(parent_table_id + 1);
    let parent_bound = DataBound::new(parent_start_key.as_ref(), parent_end_key.as_ref(), false);
    let global_index_key = gen_global_index_key(keyspace_id, parent_table_id, 0);
    must_wait(
        || {
            let shard_id = pd_client
                .get_region(&encode_bytes(&global_index_key))
                .unwrap()
                .get_id();
            let shard = kvengine.get_shard(shard_id).unwrap();
            if shard.get_schema_file().is_none() || !shard.storage_class_spec_equals(&sc_spec_ia) {
                return false;
            }
            assert!(parent_bound.contains_bound(shard.range.data_bound()));
            let (_, sst_ia_file_ids) = shard.get_local_sst_files();
            !sst_ia_file_ids.is_empty()
        },
        20,
        || "failed to apply table-level IA to global index shard".to_string(),
    );

    let partition_key = gen_row_key(keyspace_id, partition_id, 0);
    let partition_shard_id = pd_client
        .get_region(&encode_bytes(&partition_key))
        .unwrap()
        .get_id();
    let partition_shard = kvengine.get_shard(partition_shard_id).unwrap();
    assert!(partition_shard.storage_class_spec_equals(&StorageClassSpec::default()));
    let (_, partition_ia_file_ids) = partition_shard.get_local_sst_files();
    assert!(partition_ia_file_ids.is_empty());
    client.verify_data_with_ref_store();

    cluster.stop();
    oss.shutdown();
}

fn put_kv_pairs(client: &mut ClusterClient, kv_pairs: HashMap<Vec<u8>, Vec<u8>>) {
    let mut muts: Vec<Mutation> = Vec::with_capacity(kv_pairs.len());
    for (key, value) in kv_pairs {
        let mut m = Mutation::default();
        m.key = Bytes::from(key);
        m.value = Bytes::from(value);
        m.op = kvrpcpb::Op::Put;
        muts.push(m);
    }
    client.kv_mutate(muts).unwrap();
}

fn gen_global_index_key(keyspace_id: u32, table_id: i64, i: usize) -> Vec<u8> {
    let mut user_key = Vec::new();
    user_key.encode_i64(1).unwrap();
    user_key.encode_i64(i as i64).unwrap();
    make_index_key(keyspace_id, table_id, &user_key)
}

fn collect_local_sst_files_by_type(kvengine: &kvengine::Engine) -> (HashSet<u64>, HashSet<u64>) {
    let mut local_files = HashSet::new();
    let mut ia_files = HashSet::new();
    for id_ver in kvengine.get_all_shard_id_vers() {
        let Ok(shard) = kvengine.get_shard_with_ver(id_ver.id, id_ver.ver) else {
            continue;
        };
        let (shard_local_files, shard_ia_files) = shard.get_local_sst_files();
        local_files.extend(shard_local_files);
        ia_files.extend(shard_ia_files);
    }
    (local_files, ia_files)
}

async fn request_files_with_type(status_addr: &str, filter: &str) -> HashMap<String, HashSet<u64>> {
    let uri = format!("http://{status_addr}/kvengine/files_with_type?filter={filter}")
        .parse::<hyper::Uri>()
        .unwrap();
    let req = Request::get(uri).body(Body::empty()).unwrap();
    let resp = hyper::Client::new().request(req).await.unwrap();
    assert!(resp.status().is_success());
    let body = hyper::body::to_bytes(resp.into_body()).await.unwrap();
    serde_json::from_slice(&body).unwrap()
}

async fn request_storage_class_status(
    status_addr: &str,
    keyspace_id: u32,
    table_id: i64,
    target: &str,
) -> StorageClassStatusResp {
    let resp =
        request_storage_class_status_response(status_addr, keyspace_id, table_id, Some(target))
            .await;
    assert_eq!(resp.status(), StatusCode::OK);
    let body = hyper::body::to_bytes(resp.into_body()).await.unwrap();
    serde_json::from_slice(&body).unwrap()
}

async fn request_storage_class_status_response(
    status_addr: &str,
    keyspace_id: u32,
    table_id: i64,
    target: Option<&str>,
) -> hyper::Response<Body> {
    let target = target
        .map(|target| format!("&target={target}"))
        .unwrap_or_default();
    let uri = format!(
        "http://{status_addr}/kvengine/storage_class_status?keyspace_id={keyspace_id}&table_id={table_id}{target}"
    )
    .parse::<hyper::Uri>()
    .unwrap();
    let req = Request::get(uri).body(Body::empty()).unwrap();
    hyper::Client::new().request(req).await.unwrap()
}

async fn create_keyspace_region_without_splitting_table(
    cluster: &mut ServerCluster,
    keyspace_id: u32,
    table_count: usize,
) -> Vec<i64> /* table_ids */
{
    cluster
        .keyspace_manager()
        .create_single_keyspace(
            keyspace_id,
            format!("ks{}", keyspace_id),
            &CreateKeyspaceOptions {
                table_count,
                ..Default::default()
            },
            false,
        )
        .await;
    let keyspace_split_keys = get_keyspace_split_keys(keyspace_id);
    cluster
        .get_pd_client()
        .split_regions_with_retry(keyspace_split_keys, Duration::from_secs(10))
        .await
        .unwrap();
    let table_ids = cluster
        .keyspace_manager()
        .get_keyspace_meta(keyspace_id)
        .unwrap()
        .get_all_available_tables();
    table_ids
}
