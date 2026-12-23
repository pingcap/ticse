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

use kvengine::{
    context::IaCtx,
    ia::types::{FileSegmentData, FileSegmentIdent},
    metrics::{ENGINE_IA_KEYSPACE_MAIN_QUEUE_CAPACITY, ENGINE_IA_KEYSPACE_MAIN_QUEUE_SIZE},
};

use super::*;

const KEYSPACES: [u32; 2] = [901, 902];
const QUEUE_FLOOR: i64 = SEGMENT_SIZE * 256;

#[test]
fn test_ia_keyspace_ratios_isolate_cache_and_survive_restart() {
    test_util::init_log_for_test();
    let node_id = alloc_node_id();
    let (_temp_dir, mut oss, dfs_config) = prepare_dfs("test_ia_keyspace_ratios");
    let mut cluster = new_isolated_cluster(node_id, &dfs_config);
    cluster.start_schema_manager(alloc_node_id());
    for keyspace_id in KEYSPACES {
        populate_ia_keyspace(&mut cluster, node_id, keyspace_id);
        patch_ratio(&cluster, keyspace_id, "1");
    }
    let mut client = cluster.new_client();
    let engine = cluster.get_kvengine(node_id);
    let stats = engine.collect_store_usage_stats();
    let sizes = &stats.ia_data_size_by_keyspace;
    assert_eq!(sizes.len(), 2);
    assert_eq!(sizes.values().sum::<u64>(), stats.ia.data_size);
    for keyspace_id in KEYSPACES {
        let shard_size: u64 = engine
            .get_all_shard_id_vers()
            .into_iter()
            .filter_map(|id| engine.get_shard(id.id))
            .filter(|shard| shard.keyspace_id == keyspace_id)
            .map(|shard| shard.get_stats().ia.data_size)
            .sum();
        assert_eq!(sizes[&keyspace_id], shard_size);
        assert!(shard_size > (QUEUE_FLOOR * 4) as u64);
    }
    // Wait for the actual PD watch and periodic store-stats reconciliation.
    must_wait(
        || {
            client.verify_data_with_ref_store();
            KEYSPACES.iter().all(|&id| {
                queue_capacity(id) == sizes[&id] as i64
                    && ENGINE_IA_KEYSPACE_MAIN_QUEUE_SIZE
                        .with_label_values(&[&id.to_string()])
                        .get()
                        > (sizes[&id] / 2) as i64
            })
        },
        30,
        || "PD ratios did not reach keyspace capacities".into(),
    );
    let owners: HashMap<_, _> = engine
        .get_all_shard_id_vers()
        .into_iter()
        .filter_map(|id| engine.get_shard(id.id))
        .flat_map(|shard| {
            shard
                .get_all_files()
                .into_iter()
                .map(move |file| (file, shard.keyspace_id))
        })
        .collect();
    let before = stored_segments(&cluster, node_id);
    assert!(
        before
            .iter()
            .all(|(ident, id)| owners.get(&ident.file_id) == Some(id))
    );
    patch_ratio(&cluster, KEYSPACES[0], "0.25");
    must_wait(
        || queue_capacity(KEYSPACES[0]) == (sizes[&KEYSPACES[0]] / 4) as i64,
        30,
        || "hot ratio update did not reach the first queue".into(),
    );
    let shrunk = stored_segments(&cluster, node_id);
    assert_eq!(queue_capacity(KEYSPACES[1]), sizes[&KEYSPACES[1]] as i64);
    assert!(
        ENGINE_IA_KEYSPACE_MAIN_QUEUE_SIZE
            .with_label_values(&[&KEYSPACES[0].to_string()])
            .get()
            <= queue_capacity(KEYSPACES[0])
    );
    assert!(
        before
            .iter()
            .any(|(ident, &id)| id == KEYSPACES[0] && !shrunk.contains_key(ident))
    );
    assert!(
        before
            .iter()
            .filter(|(_, id)| **id == KEYSPACES[1])
            .all(|(ident, id)| shrunk.get(ident) == Some(id))
    );
    patch_ratio(&cluster, KEYSPACES[1], "0.5");
    must_wait(
        || queue_capacity(KEYSPACES[1]) == (sizes[&KEYSPACES[1]] / 2) as i64,
        30,
        || "hot ratio update did not reach the second queue".into(),
    );
    assert_eq!(
        queue_capacity(KEYSPACES[0]),
        (sizes[&KEYSPACES[0]] / 4) as i64
    );
    let before_restart = stored_segments(&cluster, node_id);
    assert!(
        shrunk
            .iter()
            .filter(|(_, id)| **id == KEYSPACES[0])
            .all(|(ident, id)| before_restart.get(ident) == Some(id))
    );
    cluster.stop_node(node_id);
    cluster.start_node(node_id, |_, _| {});
    must_wait(
        || {
            let restored = stored_segments(&cluster, node_id);
            before_restart
                .iter()
                .all(|(ident, id)| restored.get(ident) == Some(id))
                && queue_capacity(KEYSPACES[0]) == (sizes[&KEYSPACES[0]] / 4) as i64
                && queue_capacity(KEYSPACES[1]) == (sizes[&KEYSPACES[1]] / 2) as i64
        },
        30,
        || "restart did not restore queue ownership and PD ratios".into(),
    );
    client.verify_data_with_ref_store();
    cluster.stop();
    oss.shutdown();
}

fn new_isolated_cluster(node_id: u16, dfs_config: &kvengine::dfs::DFSConfig) -> ServerCluster {
    let security_config = new_security_config();
    let pd_wrapper = PdWrapper::new_test(1, &security_config, None);
    ServerClusterBuilder::new(vec![node_id], |_, conf: &mut TikvConfig| {
        conf.rocksdb.writecf.write_buffer_size = ReadableSize::kb(1);
        conf.rocksdb.writecf.block_size = ReadableSize(512);
        conf.rocksdb.writecf.target_file_size_base = ReadableSize::kb(2);
        conf.coprocessor.region_split_size = ReadableSize::kb(512);
        conf.coprocessor.region_bucket_size = ReadableSize::kb(64);
        conf.storage.block_cache.capacity = Some(ReadableSize::kb(16).into());
        conf.dfs = dfs_config.clone();
        conf.kvengine.ia.segment_size = SEGMENT_SIZE;
        conf.kvengine.ia.freq_update_interval = ReadableDuration(FREQ_UPDATE_INTERVAL);
        // 26.9 requires a nonzero small queue. Repeated reads warm the disk queue.
        conf.kvengine.ia.mem_cap = AbsoluteOrPercentSize::Abs(ReadableSize::kb(16));
        conf.kvengine.ia.disk_cap = AbsoluteOrPercentSize::Abs(ReadableSize::kb(1024));
        conf.kvengine.ia.dynamic_capacity = true;
        conf.kvengine.ia.keyspace_isolation = true;
        conf.kvengine.block_cache_type = BlockCacheType::Quick;
        conf.security = security_config.clone();
    })
    .pd(pd_wrapper)
    .build()
}

fn patch_ratio(cluster: &ServerCluster, keyspace_id: u32, ratio: &str) {
    cluster
        .get_dfs()
        .unwrap()
        .get_runtime()
        .block_on(cluster.get_pd_client().patch_keyspace_config(
            keyspace_id,
            HashMap::from([("ia_cache_ratio".into(), Some(ratio.into()))]),
            None,
        ))
        .unwrap();
}

fn queue_capacity(keyspace_id: u32) -> i64 {
    ENGINE_IA_KEYSPACE_MAIN_QUEUE_CAPACITY
        .with_label_values(&[&keyspace_id.to_string()])
        .get()
}

pub(crate) fn stored_segments(
    cluster: &ServerCluster,
    node_id: u16,
) -> HashMap<FileSegmentIdent, u32> {
    let engine = cluster.get_kvengine(node_id);
    let manager = match engine.ia_ctx() {
        IaCtx::Enabled(manager, _) => Some(manager),
        IaCtx::Disabled(_) => None,
    }
    .expect("IA must be enabled");
    cluster
        .get_dfs()
        .unwrap()
        .get_runtime()
        .block_on(manager.get_local_segments())
        .into_iter()
        .filter_map(|(ident, data, item)| {
            if !matches!(data, FileSegmentData::InStore) {
                return None;
            }
            let item = item?;
            Some((ident, item.keyspace_id()))
        })
        .collect()
}

fn populate_ia_keyspace(cluster: &mut ServerCluster, node_id: u16, keyspace_id: u32) {
    let dfs = cluster.get_dfs().unwrap();
    let table_ids = dfs
        .get_runtime()
        .block_on(create_keyspace_region_without_splitting_table(
            cluster,
            keyspace_id,
            3,
        ));
    let table_id = table_ids[1];
    let mut client = cluster.new_client();
    let ctx = Mutex::new(EvalContext::default());
    let mut tables = None;
    for (version, spec) in [
        (10, StorageClassSpec::default()),
        (11, StorageClassSpec::from(StorageClass::Ia)),
    ] {
        let kv_pairs = generate_storage_class_schema_data_for_test(
            keyspace_id,
            5,
            table_id,
            None,
            None,
            version,
            spec,
            &mut tables,
        )
        .unwrap();
        put_kv_pairs(&mut client, kv_pairs);
        if version == 10 {
            // Only the initial version writes 40 batches, enough for a non-floor target.
            for start in (0..2000).step_by(50) {
                client.put_kv(
                    start..start + 50,
                    |i: usize| gen_row_key(keyspace_id, table_id, i),
                    |i: usize| gen_row_val(&ctx, i),
                );
            }
        }
    }
    let engine = cluster.get_kvengine(node_id);
    must_wait(
        || {
            engine.get_all_shard_id_vers().into_iter().any(|id| {
                engine.get_shard_with_ver(id.id, id.ver).is_ok_and(|shard| {
                    shard.keyspace_id == keyspace_id
                        && shard
                            .storage_class_spec_equals(&StorageClassSpec::from(StorageClass::Ia))
                        && shard.get_stats().ia.data_size > (QUEUE_FLOOR * 4) as u64
                        && !shard.get_local_sst_files().1.is_empty()
                })
            })
        },
        20,
        || "IA files were not created for the keyspace".into(),
    );
}
