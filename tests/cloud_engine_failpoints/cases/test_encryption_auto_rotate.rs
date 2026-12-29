// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
    time::Duration,
};

use bytes::Buf;
use cloud_encryption::KeyspaceEncryptionConfig;
use encryption_conf_change::{
    EncryptionConfChangeManager, EncryptionMetaGenMode, GenMetaRequest,
    KEYSPACE_CONFIG_ENCRYPTION_META_DATA_ROTATION_PERIOD, OwnerCheckMode,
};
use kvenginepb::EncryptionMeta;
use kvproto::{kvrpcpb::UnsafeDestroyRangeRequest, raft_cmdpb::RaftCmdRequest};
use pd_client::PdClient;
use protobuf::Message;
use rfstore::store::{
    CustomBuilder, CustomRaftLogType, ProposalContext, get_custom_log, load_raft_engine_meta,
};
use schema::schema::{StorageClass, StorageClassSpec};
use test_cloud_server::{
    MajorCompactionTarget, ServerCluster, ServerClusterBuilder, alloc_node_id_vec,
    client::ClusterClient, oss::prepare_dfs, try_wait,
};
use tikv::config::TikvConfig;
use tikv_util::info;
use tokio::runtime::Runtime;

use super::{FailpointGuard, new_security_config};

fn split_encrypted_keyspace(cluster: &ServerCluster, keyspace_id: u32) -> ClusterClient {
    cluster
        .get_pd_client()
        .set_keyspace_encryption(
            keyspace_id,
            KeyspaceEncryptionConfig {
                enabled: true,
                cmek_id: Some("random".into()),
                vendor: Some("test".into()),
                ..Default::default()
            },
        )
        .unwrap();
    create_keyspace_meta(cluster, keyspace_id, &Runtime::new().unwrap());
    let mut client = cluster.new_client();
    client.split_keyspaces(keyspace_id..keyspace_id + 2);
    client
}

fn destroy_keyspace_range(client: &ClusterClient, store: u64, start: &[u8], end: &[u8]) {
    let mut req = UnsafeDestroyRangeRequest::default();
    req.set_start_key(start.to_vec());
    req.set_end_key(end.to_vec());
    let response = client
        .get_kv_client(store)
        .unsafe_destroy_range(&req)
        .unwrap();
    assert!(
        !response.has_region_error() && response.get_error().is_empty(),
        "{:?}",
        response,
    );
}

#[test]
fn test_destroy_range_clears_encrypted_keyspace_before_consecutive_merges() {
    let (_base, mut oss, dfs) = prepare_dfs("destroy_encrypted_keyspace");
    let nodes = alloc_node_id_vec(3);
    let node = nodes[0];
    let keyspace_id = 255;
    let configure = {
        let dfs = dfs.clone();
        move |_: u16, cfg: &mut TikvConfig| {
            cfg.dfs = dfs.clone();
            cfg.security = new_security_config();
            cfg.kvengine.max_del_range_delay = tikv_util::config::ReadableDuration::millis(100);
            cfg.kvengine.blob_table_build_options.min_blob_size = 1024;
            cfg.kvengine.blob_table_build_options.target_blob_table_size = 1;
            cfg.kvengine.per_keyspace_configs = vec![kvengine::KvEnginePerKeyspaceConfig {
                keyspace: keyspace_id,
                enable_blob: true,
                ..Default::default()
            }];
            // Preserve the stale storage-class fixture without table schemas.
            cfg.raft_store.split_region_check_tick_interval =
                tikv_util::config::ReadableDuration::hours(1);
            // Keep encryption sync logs available for restart recovery.
            cfg.raft_store.raft_log_gc_tick_interval =
                tikv_util::config::ReadableDuration::hours(1);
        }
    };
    let mut cluster = ServerClusterBuilder::new(nodes.clone(), configure.clone()).build();
    cluster.wait_region_replicated(&[], 3);
    let pd = cluster.get_pd_client();
    pd.disable_default_operator();
    let mut client = split_encrypted_keyspace(&cluster, keyspace_id);
    let (start, boundary) = api_version::ApiV2::get_txn_keyspace_range(keyspace_id);
    let middle = [start.as_slice(), b"m"].concat();
    client.try_split(&middle, 10).unwrap();
    let left = client.get_region_id(&start);
    let right = client.get_region_id(&middle);
    assert!(try_wait(
        || nodes
            .iter()
            .all(|&node| [left, right].iter().all(|&region| cluster
                .get_kvengine(node)
                .get_shard(region)
                .is_some_and(|shard| shard.get_initial_flushed()
                    && shard.get_property(kvengine::ENCRYPTION_META_KEY).is_some()))),
        30,
    ));

    // Sync encryption and storage class without writing rows to the left shard.
    let storage_class: StorageClassSpec = StorageClass::Standard.into();
    for (region, key) in [(left, &start), (right, &middle)] {
        let encryption_meta = cluster
            .get_kvengine(node)
            .get_shard(region)
            .unwrap()
            .get_property(kvengine::ENCRYPTION_META_KEY)
            .unwrap();
        for (property, value) in [
            (kvengine::STORAGE_CLASS_KEY, storage_class.marshal()),
            (kvengine::ENCRYPTION_META_KEY, encryption_meta.to_vec()),
        ] {
            let mut ctx = client.new_rpc_ctx(region, key).unwrap();
            let mut cs = kvengine::new_change_set(region, ctx.get_region_epoch().get_version());
            cs.set_property_key(property.to_string());
            cs.set_property_value(value);
            let mut builder = CustomBuilder::new();
            builder.set_change_set(&cs);
            let mut req = RaftCmdRequest::default();
            req.mut_header().set_region_id(region);
            req.mut_header().set_region_epoch(ctx.take_region_epoch());
            req.mut_header().set_peer(ctx.take_peer());
            req.set_custom_request(builder.build());
            let response = cluster.send_raft_command(req).unwrap();
            assert!(!response.get_header().has_error(), "{:?}", response);
        }
    }

    // The right shard contains an encrypted SST and blob hidden by deletion.
    client.put_kv(
        [0],
        |_| [middle.as_slice(), b"row"].concat(),
        |_| vec![42; 4096],
    );
    cluster.flush_memtable(right).unwrap();
    assert!(cluster.wait_for_memtable_flushed(right, Duration::from_secs(30)));
    cluster.request_major_compaction(
        MajorCompactionTarget::Region(right),
        false,
        Duration::from_secs(10),
    );
    assert!(try_wait(
        || !cluster
            .get_kvengine(node)
            .get_shard(right)
            .unwrap()
            .get_all_blob_files()
            .is_empty(),
        30,
    ));
    let compact_guard = FailpointGuard::new().cfg("kvengine_compact", "return");
    let right_leader = cluster.leader_of_region(right).unwrap().get_store_id();
    let stores = nodes
        .iter()
        .map(|&node| cluster.get_store_id(node))
        .filter(|&store| store != right_leader);
    for store in std::iter::once(right_leader).chain(stores) {
        destroy_keyspace_range(&client, store, &start, &boundary);
    }
    assert!(
        !cluster
            .get_snap(node, &middle)
            .has_data_in_prefix(&start)
            .unwrap()
    );
    assert!(try_wait(
        || nodes.iter().all(|&node| {
            let engine = cluster.get_kvengine(node);
            [left, right].iter().all(|&region| {
                let shard = engine.get_shard(region).unwrap();
                !shard.get_del_prefixes().is_empty()
                    && shard.is_encrypted()
                    && shard.get_storage_class_spec() == storage_class
            }) && {
                let shard = engine.get_shard(right).unwrap();
                !shard.get_all_sst_files().is_empty() && !shard.get_all_blob_files().is_empty()
            }
        }),
        30,
    ));

    drop(compact_guard);
    let check_cleared = |cluster: &ServerCluster, replicas: &[u16], regions: &[u64]| {
        replicas.iter().all(|&node| {
            let engine = cluster.get_kvengine(node);
            regions.iter().all(|&region| {
                let Some(shard) = engine.get_shard(region) else {
                    return false;
                };
                engine.trigger_compact(shard.id_ver());
                shard.get_del_prefixes().is_empty()
                    && !shard.is_encrypted()
                    && [
                        kvengine::ENCRYPTION_KEY,
                        kvengine::ENCRYPTION_META_KEY,
                        kvengine::STORAGE_CLASS_KEY,
                    ]
                    .iter()
                    .all(|key| shard.get_property(key).is_none())
                    && shard.get_storage_class_spec() == StorageClassSpec::default()
                    && shard.get_all_files().is_empty()
                    && engine
                        .get_encryption_key_manager()
                        .current_key_by_shard(region)
                        .is_err()
            })
        })
    };
    assert!(try_wait(
        || check_cleared(&cluster, &nodes, &[left, right]),
        30,
    ));

    // Recovery must not replay old encryption or storage-class properties.
    cluster.stop_node(node);
    cluster.start_node(node, configure.clone());
    assert!(check_cleared(&cluster, &nodes, &[left, right]));

    // Merge the right shard across keyspaces, then merge the cleared left shard.
    assert!(client.try_merge_and_wait(&middle, &boundary, 30));
    assert!(client.try_merge_and_wait(&start, &middle, 30));
    client.clear_region_cache();
    let merged = client.get_region_id(&start);
    cluster.stop_node(node);
    cluster.start_node(node, configure);
    let shard = cluster.get_kvengine(node).get_shard(merged).unwrap();
    assert_eq!(shard.outer_start.as_ref(), start);
    assert_eq!(
        shard.outer_end.as_ref(),
        api_version::ApiV2::get_txn_keyspace_prefix(keyspace_id + 2)
    );
    assert!(check_cleared(&cluster, &[node], &[merged]));
    cluster.stop();
    oss.graceful_shutdown();
}

#[test]
fn test_destroy_range_recovers_past_old_encrypted_switch_memtable() {
    let (_base, mut oss, dfs) = prepare_dfs("destroy_old_encrypted_switch");
    let node = alloc_node_id_vec(1)[0];
    let keyspace_id = 255;
    let configure = move |_: u16, cfg: &mut TikvConfig| {
        cfg.dfs = dfs.clone();
        cfg.security = new_security_config();
        cfg.kvengine.max_del_range_delay = tikv_util::config::ReadableDuration::millis(100);
        cfg.raft_store.enable_kv_engine_meta_diff = true;
        // Exercise metadata diffs without an incidental full rewrite.
        cfg.raft_store.kv_engine_meta_diff_rewrite_percent = 10_000;
        // Keep the old control entry above the persisted data boundary.
        cfg.raft_store.raft_log_gc_tick_interval = tikv_util::config::ReadableDuration::hours(1);
        cfg.raft_store.maintenance_tick_interval = tikv_util::config::ReadableDuration::hours(1);
    };
    let mut cluster = ServerClusterBuilder::new(vec![node], configure.clone()).build();
    cluster.get_pd_client().disable_default_operator();
    let mut client = split_encrypted_keyspace(&cluster, keyspace_id);
    let (start, end) = api_version::ApiV2::get_txn_keyspace_range(keyspace_id);
    let region = client.get_region_id(&start);
    let engine = cluster.get_kvengine(node);
    assert!(try_wait(
        || engine
            .get_shard(region)
            .is_some_and(|shard| shard.get_initial_flushed() && shard.is_encrypted()),
        30,
    ));
    let shard = engine.get_shard(region).unwrap();
    let key = shard
        .get_encryption_state()
        .resolve_ready_key()
        .unwrap()
        .unwrap();
    let ctx = client.new_rpc_ctx(region, &start).unwrap();
    let peer_id = ctx.get_peer().get_id();
    let raft = cluster.get_rfengine(node);

    // Replay the same range cleanup command a legacy leader would have written.
    let mut legacy_destroy = kvengine::new_change_set(region, ctx.get_region_epoch().get_version());
    legacy_destroy.mut_destroy_range();
    legacy_destroy.set_property_key(kvengine::DEL_PREFIXES_KEY.to_string());
    legacy_destroy.set_property_value(
        kvengine::DeletePrefixes::new_with_keyspace_id(keyspace_id)
            .merge_prefix(&start)
            .marshal(),
    );
    let mut builder = CustomBuilder::new();
    builder.set_change_set(&legacy_destroy);
    let mut req = RaftCmdRequest::default();
    req.mut_header().set_region_id(region);
    req.mut_header()
        .set_region_epoch(ctx.get_region_epoch().clone());
    req.mut_header().set_peer(ctx.get_peer().clone());
    req.set_custom_request(builder.build());
    let response = cluster.send_raft_command(req).unwrap();
    assert!(!response.get_header().has_error(), "{:?}", response);
    assert!(shard.is_encrypted());
    let legacy_index = shard.get_meta_sequence();

    // Re-encode an empty switch as an old binary's encrypted control entry.
    cluster.flush_memtable(region).unwrap();
    let switch_index = shard.get_write_sequence();
    let meta = load_raft_engine_meta(&raft, peer_id).unwrap();
    assert!(meta.get_snapshot().data_sequence < legacy_index);
    assert!(legacy_index < switch_index);
    let mut entries = vec![];
    raft.fetch_raft_entries_to(
        peer_id,
        switch_index,
        raft.get_peer_stats(peer_id).last_idx + 1,
        None,
        &mut entries,
        None,
    )
    .unwrap();
    let entry = entries.first_mut().unwrap();
    let mut req = RaftCmdRequest::default();
    req.merge_from_bytes(&entry.data).unwrap();
    assert_eq!(
        get_custom_log(&req).unwrap().get_type(),
        CustomRaftLogType::SwitchMemTable,
    );
    let mut encrypted = key.encryption_header().to_be_bytes().to_vec();
    key.encrypt(&entry.data, region, switch_index as u32, &mut encrypted);
    entry.set_data(encrypted.into());
    entry.set_context(ProposalContext::ENCRYPTED.to_vec().into());
    let mut wb = rfengine::WriteBatch::new();
    for entry in entries {
        wb.append_raft_log(peer_id, region, keyspace_id, &entry);
    }
    raft.write(wb).unwrap();

    // Restart across the legacy destroy and the ciphertext that follows it.
    drop(shard);
    drop(engine);
    drop(raft);
    cluster.stop_node(node);
    cluster.start_node(node, configure.clone());
    let engine = cluster.get_kvengine(node);
    let shard = engine.get_shard(region).unwrap();
    assert!(try_wait(|| shard.get_write_sequence() >= switch_index, 3));
    assert!(shard.is_encrypted());
    let raft = cluster.get_rfengine(node);

    // Retire the empty keyspace without waiting for Raft log GC.
    destroy_keyspace_range(&client, cluster.get_store_id(node), &start, &end);
    assert!(try_wait(
        || {
            engine.trigger_compact(shard.id_ver());
            !shard.is_encrypted() && shard.get_del_prefixes().is_empty()
        },
        30,
    ));
    let meta = load_raft_engine_meta(&raft, peer_id).unwrap();
    let cleanup_index = meta.sequence;
    let cleanup_term = raft.get_raft_entry(peer_id, cleanup_index).unwrap().term;
    let term =
        kvengine::get_shard_property(kvengine::TERM_KEY, meta.get_snapshot().get_properties())
            .unwrap();
    assert_eq!(meta.get_snapshot().data_sequence, cleanup_index);
    assert_eq!(term.as_slice().get_u64_le(), cleanup_term);
    // The checkpoint must survive future compaction of metadata diffs.
    let mut base = kvenginepb::ChangeSet::default();
    base.merge_from_bytes(
        &raft
            .get_state(peer_id, rfengine::KV_ENGINE_META_KEY)
            .unwrap(),
    )
    .unwrap();
    assert_eq!(base.get_snapshot().data_sequence, cleanup_index);
    drop(shard);
    drop(engine);
    drop(raft);

    // Recovery must pass the old ciphertext and still apply a later merge.
    cluster.stop_node(node);
    cluster.start_node(node, configure);
    let engine = cluster.get_kvengine(node);
    let shard = engine.get_shard(region).unwrap();
    assert!(try_wait(|| shard.get_write_sequence() >= cleanup_index, 3));
    assert!(!shard.is_encrypted());
    assert!(shard.get_all_files().is_empty());
    assert!(client.try_merge_and_wait(&start, &end, 30));
    cluster.stop();
    oss.graceful_shutdown();
}

const AUTO_ROTATE_FAILPOINT: &str = "mock_cmek_auto_rotate_check_interval";
const AUTO_ROTATE_MIN_PERIOD_FAILPOINT: &str = "mock_cmek_auto_rotate_min_rotation_period";

fn create_keyspace_meta(cluster: &ServerCluster, keyspace_id: u32, runtime: &Runtime) {
    runtime.block_on(cluster.keyspace_manager().create_single_keyspace(
        keyspace_id,
        format!("ks{keyspace_id}"),
        &Default::default(),
        false,
    ));
}

fn wait_for_anchor_region_ready(
    cluster: &ServerCluster,
    node_id: u16,
    pd_client: &dyn PdClient,
    keyspace_id: u32,
) -> u64 {
    let ok = try_wait(
        || {
            let kvengine = cluster.get_kvengine(node_id);
            let ks_start_key = api_version::ApiV2::get_keyspace_prefix_by_id(keyspace_id);
            let encoded_key = txn_types::Key::from_raw(&ks_start_key).into_encoded();
            if let Ok(region) = pd_client.get_region(&encoded_key) {
                if let Some(shard) = kvengine.get_shard(region.get_id()) {
                    return shard.get_property(kvengine::ENCRYPTION_META_KEY).is_some();
                }
            }
            false
        },
        30,
    );
    assert!(ok, "anchor region should have encryption meta");
    let ks_start_key = api_version::ApiV2::get_keyspace_prefix_by_id(keyspace_id);
    let encoded_key = txn_types::Key::from_raw(&ks_start_key).into_encoded();
    pd_client.get_region(&encoded_key).unwrap().get_id()
}

fn read_shard_current_file_id(cluster: &ServerCluster, node_id: u16, region_id: u64) -> u64 {
    let kvengine = cluster.get_kvengine(node_id);
    let shard = kvengine.get_shard(region_id).unwrap();
    let meta_bytes = shard
        .get_property(kvengine::ENCRYPTION_META_KEY)
        .expect("Shard should have encryption meta");
    let mut meta = EncryptionMeta::default();
    meta.merge_from_bytes(&meta_bytes).unwrap();
    meta.get_current().get_file_id()
}

/// End-to-end test of the per-keyspace CMEK data-key auto-rotate loop driven
/// by the anchor region leader.
///
/// Sketch:
/// 1. Arm the `mock_cmek_auto_rotate_check_interval` failpoint so the loop
///    ticks every 50ms instead of once a day. The loop's first wake-up is now
///    jittered, but it is capped by the same failpoint-controlled interval.
/// 2. Bring up a one-node cluster with CMEK enabled on the keyspace; the
///    keyspace's initial encryption meta has `current_file_id = F0`.
/// 3. Wait a little over the rotation period so the data key is old enough to
///    exceed `max_data_key_age` when the loop asks to rotate.
/// 4. Write `encryption_meta_data_rotation_period=1s` into PD to opt the
///    keyspace in after enabling the store-level auto-rotation switch.
/// 5. Assert the auto loop rotates at least once: PD's `current_file_id`
///    advances past `F0` and `next_file_id` falls back to 0 (finalized).
/// 6. Assert the shard picks up the new `current_file_id` too.
#[test]
fn test_cmek_data_key_auto_rotate_end_to_end() {
    test_util::init_log_for_test();
    // NB: the cloud_engine_failpoints runner already wraps each test with
    // `fail::FailScenario::setup()` via `test_util::run_failpoint_tests`;
    // calling it again here would deadlock on the registry mutex.

    let keyspace_id = 1u32;

    // Arm the tick-interval failpoint **before** the cluster starts so the
    // anchor-region leader's auto-rotate loop caps both its first wake-up and
    // later cadence at 50ms instead of the production 24-hour interval.
    fail::cfg(AUTO_ROTATE_FAILPOINT, "return(50)").unwrap();
    fail::cfg(AUTO_ROTATE_MIN_PERIOD_FAILPOINT, "return(0)").unwrap();

    let (_base_dir, mut oss, dfs_config) = prepare_dfs("test_cmek_auto_rotate");
    let nodes = alloc_node_id_vec(1);
    let dfs_config_clone = dfs_config.clone();

    let cluster = ServerClusterBuilder::new(nodes.clone(), move |_, conf: &mut TikvConfig| {
        conf.dfs = dfs_config_clone.clone();
        conf.security = new_security_config();
        conf.raft_store.enable_cmek_auto_rotation = true;
    })
    .pd_server_cnt(1)
    .build();

    let node_id = nodes[0];
    let pd_client = cluster.get_pd_client();
    let runtime = Runtime::new().unwrap();

    // `load_keyspace_encryption_status_from_pd` goes through PD's keyspace
    // manager; `set_keyspace_encryption` alone does not register the
    // keyspace meta there, so the auto-rotate loop would see
    // `KeyspaceNotFound` forever without this.
    create_keyspace_meta(&cluster, keyspace_id, &runtime);

    let encryption_cfg = KeyspaceEncryptionConfig {
        enabled: true,
        cmek_id: Some("random".into()),
        vendor: Some("test".into()),
        ..Default::default()
    };
    pd_client
        .set_keyspace_encryption(keyspace_id, encryption_cfg)
        .unwrap();

    let mut client = cluster.new_client();
    client.split_keyspaces(keyspace_id..keyspace_id + 1);
    cluster.wait_pd_region_count(3);

    let region_id =
        wait_for_anchor_region_ready(&cluster, node_id, pd_client.as_ref(), keyspace_id);
    let baseline_file_id = read_shard_current_file_id(&cluster, node_id, region_id);
    info!(
        "initial shard current_file_id before auto rotation: {}",
        baseline_file_id
    );

    // Give the initial data key enough age to pass `max_data_key_age=1s` when
    // the loop eventually calls `derive_rotate_data_key`.
    thread::sleep(Duration::from_millis(1500));

    let mut patch = std::collections::HashMap::new();
    patch.insert(
        KEYSPACE_CONFIG_ENCRYPTION_META_DATA_ROTATION_PERIOD.to_owned(),
        Some("1s".to_owned()),
    );
    runtime
        .block_on(pd_client.patch_keyspace_config(keyspace_id, patch, None))
        .unwrap();

    let mgr = EncryptionConfChangeManager::new(pd_client.clone(), OwnerCheckMode::Disabled);
    let auto_ok = try_wait(
        || {
            let status = match mgr.load_keyspace_encryption_status_from_pd(keyspace_id) {
                Ok(s) => s,
                Err(_) => return false,
            };
            status.meta_state.current_file_id > baseline_file_id
                && status.meta_state.next_file_id == 0
        },
        30,
    );
    assert!(
        auto_ok,
        "PD current_file_id should advance past {} via auto rotation",
        baseline_file_id,
    );

    let new_file_id = mgr
        .load_keyspace_encryption_status_from_pd(keyspace_id)
        .unwrap()
        .meta_state
        .current_file_id;
    info!("auto rotation advanced current_file_id to {}", new_file_id);

    let shard_ok = try_wait(
        || read_shard_current_file_id(&cluster, node_id, region_id) == new_file_id,
        30,
    );
    assert!(shard_ok, "shard current_file_id should track PD");

    fail::remove(AUTO_ROTATE_FAILPOINT);
    fail::remove(AUTO_ROTATE_MIN_PERIOD_FAILPOINT);

    drop(cluster);
    oss.graceful_shutdown();
}

/// Verifies that when the configured rotation period is shorter than the
/// background loop's regular cadence, the next idle check is still bounded by
/// the rotation period rather than the larger regular interval.
#[test]
fn test_cmek_data_key_auto_rotate_idle_check_uses_rotation_period() {
    test_util::init_log_for_test();

    let keyspace_id = 1u32;

    // Start with a short cadence so the first wake-up happens quickly and the
    // loop is definitely running before we stretch later checks out.
    fail::cfg(AUTO_ROTATE_FAILPOINT, "return(50)").unwrap();
    fail::cfg(AUTO_ROTATE_MIN_PERIOD_FAILPOINT, "return(0)").unwrap();

    let (_base_dir, mut oss, dfs_config) =
        prepare_dfs("test_cmek_auto_rotate_idle_check_uses_rotation_period");
    let nodes = alloc_node_id_vec(1);
    let dfs_config_clone = dfs_config.clone();

    let cluster = ServerClusterBuilder::new(nodes.clone(), move |_, conf: &mut TikvConfig| {
        conf.dfs = dfs_config_clone.clone();
        conf.security = new_security_config();
        conf.raft_store.enable_cmek_auto_rotation = true;
    })
    .pd_server_cnt(1)
    .build();

    let node_id = nodes[0];
    let pd_client = cluster.get_pd_client();
    let runtime = Runtime::new().unwrap();

    create_keyspace_meta(&cluster, keyspace_id, &runtime);

    let encryption_cfg = KeyspaceEncryptionConfig {
        enabled: true,
        cmek_id: Some("random".into()),
        vendor: Some("test".into()),
        ..Default::default()
    };
    pd_client
        .set_keyspace_encryption(keyspace_id, encryption_cfg)
        .unwrap();

    let mut client = cluster.new_client();
    client.split_keyspaces(keyspace_id..keyspace_id + 1);
    cluster.wait_pd_region_count(3);

    let region_id =
        wait_for_anchor_region_ready(&cluster, node_id, pd_client.as_ref(), keyspace_id);
    let baseline_file_id = read_shard_current_file_id(&cluster, node_id, region_id);

    // After the loop is known to exist, widen the regular cadence to 5s. The
    // configured rotation period below is only 1s, so a correct implementation
    // must still re-check within ~1s instead of sleeping for the full 5s.
    fail::cfg(AUTO_ROTATE_FAILPOINT, "return(5000)").unwrap();

    let mut patch = std::collections::HashMap::new();
    patch.insert(
        KEYSPACE_CONFIG_ENCRYPTION_META_DATA_ROTATION_PERIOD.to_owned(),
        Some("1s".to_owned()),
    );
    runtime
        .block_on(pd_client.patch_keyspace_config(keyspace_id, patch, None))
        .unwrap();

    let mgr = EncryptionConfChangeManager::new(pd_client.clone(), OwnerCheckMode::Disabled);
    let auto_ok = try_wait(
        || {
            let status = match mgr.load_keyspace_encryption_status_from_pd(keyspace_id) {
                Ok(s) => s,
                Err(_) => return false,
            };
            status.meta_state.current_file_id > baseline_file_id
                && status.meta_state.next_file_id == 0
        },
        4,
    );
    assert!(
        auto_ok,
        "auto rotation should re-check based on the 1s rotation period instead of the 5s regular cadence",
    );

    fail::remove(AUTO_ROTATE_FAILPOINT);
    fail::remove(AUTO_ROTATE_MIN_PERIOD_FAILPOINT);

    drop(cluster);
    oss.graceful_shutdown();
}

/// Verifies that the auto-rotate loop leaves a keyspace alone until it opts in:
/// a conf change staged while `encryption_meta_data_rotation_period` is unset
/// (as enable/switch CMEK or a manual rotation leaves it) is not rolled out by
/// the loop, and is rolled out once a rotation period is configured.
#[test]
fn test_cmek_auto_rotate_needs_rotation_period_to_start_pending_rollout() {
    test_util::init_log_for_test();

    let keyspace_id = 1u32;

    fail::cfg(AUTO_ROTATE_FAILPOINT, "return(50)").unwrap();
    fail::cfg(AUTO_ROTATE_MIN_PERIOD_FAILPOINT, "return(0)").unwrap();

    let (_base_dir, mut oss, dfs_config) =
        prepare_dfs("test_cmek_auto_rotate_needs_rotation_period");
    let nodes = alloc_node_id_vec(1);
    let dfs_config_clone = dfs_config.clone();

    let cluster = ServerClusterBuilder::new(nodes.clone(), move |_, conf: &mut TikvConfig| {
        conf.dfs = dfs_config_clone.clone();
        conf.security = new_security_config();
        conf.raft_store.enable_cmek_auto_rotation = true;
    })
    .pd_server_cnt(1)
    .build();

    let node_id = nodes[0];
    let pd_client = cluster.get_pd_client();
    let runtime = Runtime::new().unwrap();

    create_keyspace_meta(&cluster, keyspace_id, &runtime);

    let encryption_cfg = KeyspaceEncryptionConfig {
        enabled: true,
        cmek_id: Some("random".into()),
        vendor: Some("test".into()),
        ..Default::default()
    };
    pd_client
        .set_keyspace_encryption(keyspace_id, encryption_cfg)
        .unwrap();

    let mut client = cluster.new_client();
    client.split_keyspaces(keyspace_id..keyspace_id + 1);
    cluster.wait_pd_region_count(3);

    let region_id =
        wait_for_anchor_region_ready(&cluster, node_id, pd_client.as_ref(), keyspace_id);
    let baseline_file_id = read_shard_current_file_id(&cluster, node_id, region_id);

    // Stage a rotation by hand, without configuring a rotation period.
    let mgr = EncryptionConfChangeManager::new(pd_client.clone(), OwnerCheckMode::Disabled);
    let gen_result = runtime
        .block_on(mgr.handle_gen_meta(GenMetaRequest {
            keyspace_id,
            mode: EncryptionMetaGenMode::RotateDataKey {
                max_data_key_age: None,
            },
        }))
        .unwrap();
    assert!(gen_result.pd_updated);
    let staged_file_id = gen_result.pd_after.next_file_id;
    assert!(staged_file_id > baseline_file_id);

    // The loop checks every 50ms; give it plenty of chances to start the
    // rollout on its own.
    thread::sleep(Duration::from_secs(2));
    let status = mgr
        .load_keyspace_encryption_status_from_pd(keyspace_id)
        .unwrap();
    assert_eq!(
        status.meta_state.next_file_id, staged_file_id,
        "the auto-rotate loop must not start a rollout for a keyspace without rotation period",
    );
    assert_eq!(
        read_shard_current_file_id(&cluster, node_id, region_id),
        baseline_file_id
    );

    // Opting in lets the loop finish the pending rollout. The 1d period keeps it
    // from generating another meta once the rollout is done.
    let mut patch = std::collections::HashMap::new();
    patch.insert(
        KEYSPACE_CONFIG_ENCRYPTION_META_DATA_ROTATION_PERIOD.to_owned(),
        Some("1d".to_owned()),
    );
    runtime
        .block_on(pd_client.patch_keyspace_config(keyspace_id, patch, None))
        .unwrap();

    let rolled_out = try_wait(
        || {
            let status = match mgr.load_keyspace_encryption_status_from_pd(keyspace_id) {
                Ok(s) => s,
                Err(_) => return false,
            };
            status.meta_state.current_file_id == staged_file_id
                && status.meta_state.next_file_id == 0
        },
        30,
    );
    assert!(
        rolled_out,
        "the auto-rotate loop should roll out file_id {} once the rotation period is set",
        staged_file_id,
    );
    let shard_ok = try_wait(
        || read_shard_current_file_id(&cluster, node_id, region_id) == staged_file_id,
        30,
    );
    assert!(shard_ok, "shard current_file_id should track PD");

    fail::remove(AUTO_ROTATE_FAILPOINT);
    fail::remove(AUTO_ROTATE_MIN_PERIOD_FAILPOINT);

    drop(cluster);
    oss.graceful_shutdown();
}

/// The default store-level switch prevents background task creation, including
/// heartbeat retries, while explicit rotation and rollout requests still work.
#[test]
fn test_cmek_auto_rotation_disabled_by_default_allows_manual_rotation() {
    test_util::init_log_for_test();

    let keyspace_id = 1u32;
    let loop_entries = Arc::new(AtomicUsize::new(0));
    let loop_entries_clone = loop_entries.clone();
    // The loop reads its check interval before sleeping or querying PD. Count
    // those reads to catch task creation even if it skips rotation later.
    let _failpoint_guard = FailpointGuard::new().cfg_callback(AUTO_ROTATE_FAILPOINT, move || {
        loop_entries_clone.fetch_add(1, Ordering::SeqCst);
    });

    let (_base_dir, mut oss, dfs_config) =
        prepare_dfs("test_cmek_auto_rotation_disabled_by_default");
    let nodes = alloc_node_id_vec(1);
    let cluster = ServerClusterBuilder::new(nodes.clone(), move |_, conf: &mut TikvConfig| {
        conf.dfs = dfs_config.clone();
        conf.security = new_security_config();
        assert!(!conf.raft_store.enable_cmek_auto_rotation);
    })
    .pd_server_cnt(1)
    .build();

    let node_id = nodes[0];
    let pd_client = cluster.get_pd_client();
    let runtime = Runtime::new().unwrap();
    create_keyspace_meta(&cluster, keyspace_id, &runtime);
    pd_client
        .set_keyspace_encryption(
            keyspace_id,
            KeyspaceEncryptionConfig {
                enabled: true,
                cmek_id: Some("random".into()),
                vendor: Some("test".into()),
                ..Default::default()
            },
        )
        .unwrap();

    // Enable rotation in PD before the anchor becomes leader. The store-level
    // default must prevent both role changes and later heartbeats from spawning
    // a loop, regardless of this keyspace's configuration.
    let mut patch = std::collections::HashMap::new();
    patch.insert(
        KEYSPACE_CONFIG_ENCRYPTION_META_DATA_ROTATION_PERIOD.to_owned(),
        Some("1s".to_owned()),
    );
    runtime
        .block_on(pd_client.patch_keyspace_config(keyspace_id, patch, None))
        .unwrap();

    let mut client = cluster.new_client();
    client.split_keyspaces(keyspace_id..keyspace_id + 1);
    cluster.wait_pd_region_count(3);
    let region_id =
        wait_for_anchor_region_ready(&cluster, node_id, pd_client.as_ref(), keyspace_id);
    let baseline_file_id = read_shard_current_file_id(&cluster, node_id, region_id);

    // Manual metadata generation must remain available while automatic
    // scheduling is disabled.
    let mgr = EncryptionConfChangeManager::new(pd_client.clone(), OwnerCheckMode::Disabled);
    let gen_result = runtime
        .block_on(mgr.handle_gen_meta(GenMetaRequest {
            keyspace_id,
            mode: EncryptionMetaGenMode::RotateDataKey {
                max_data_key_age: None,
            },
        }))
        .unwrap();
    assert!(gen_result.pd_updated);
    let staged_file_id = gen_result.pd_after.next_file_id;
    assert!(staged_file_id > baseline_file_id);

    // The test cluster sends leader heartbeats every 100ms. Allow several
    // heartbeats to exercise task creation before starting the rollout manually.
    thread::sleep(Duration::from_secs(2));
    assert_eq!(loop_entries.load(Ordering::SeqCst), 0);
    let status = mgr
        .load_keyspace_encryption_status_from_pd(keyspace_id)
        .unwrap();
    assert_eq!(status.meta_state.next_file_id, staged_file_id);
    assert_eq!(
        status.meta_state.current_file_id,
        gen_result.pd_after.current_file_id
    );
    assert_eq!(
        read_shard_current_file_id(&cluster, node_id, region_id),
        baseline_file_id
    );

    let response = runtime
        .block_on(mgr.request_start_rollout_job_on_owner(keyspace_id))
        .unwrap();
    assert!(response.started);
    let rolled_out = try_wait(
        || {
            let status = mgr
                .load_keyspace_encryption_status_from_pd(keyspace_id)
                .unwrap();
            status.meta_state.current_file_id == staged_file_id
                && status.meta_state.next_file_id == 0
                && read_shard_current_file_id(&cluster, node_id, region_id) == staged_file_id
        },
        30,
    );
    assert!(
        rolled_out,
        "manual rotation should finalize in PD and the shard"
    );
    assert_eq!(loop_entries.load(Ordering::SeqCst), 0);

    drop(cluster);
    oss.graceful_shutdown();
}
