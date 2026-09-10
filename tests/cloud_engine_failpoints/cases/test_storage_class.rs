// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{collections::HashMap, time::Duration};

use api_version::ApiV2;
use bytes::Bytes;
use kvengine::{
    self, STORAGE_CLASS_KEY,
    metrics::{
        ENGINE_STORAGE_CLASS_TRANSITION_REGION_FINISHED,
        ENGINE_STORAGE_CLASS_TRANSITION_REGION_INFLIGHT,
        ENGINE_STORAGE_CLASS_TRANSITION_REGION_PENDING,
    },
    table::sstable::BlockCacheType,
};
use kvproto::kvrpcpb;
use pd_client::PdClient;
use schema::{
    generate_storage_class_schema_data_for_test,
    schema::{StorageClass, StorageClassSpec},
};
use test_cloud_server::{
    ServerClusterBuilder, client::ClusterClient, keyspace::CreateKeyspaceOptions, must_wait,
    oss::prepare_dfs, util::Mutation,
};
use test_pd_client::PdWrapper;
use tikv::config::TikvConfig;
use tikv_util::{
    codec::bytes::encode_bytes,
    config::{AbsoluteOrPercentSize, ReadableDuration, ReadableSize},
};

use super::{FailpointGuard, alloc_node_id, i_to_row_key, i_to_val, new_security_config};

const SEGMENT_SIZE: i64 = 64;
const FREQ_UPDATE_INTERVAL: Duration = Duration::from_secs(1);

#[test]
fn test_storage_class_transition_region_cap_queues_regions() {
    let node_id = alloc_node_id();
    let (_temp_dir, mut oss, dfs_config) =
        prepare_dfs("test_storage_class_transition_region_cap_queues_regions");
    let security_config = new_security_config();
    let pd_wrapper = PdWrapper::new_test(1, &security_config, None);
    let mut cluster = ServerClusterBuilder::new(vec![node_id], |_, conf: &mut TikvConfig| {
        conf.rocksdb.writecf.write_buffer_size = ReadableSize::kb(1);
        conf.rocksdb.writecf.block_size = ReadableSize(512);
        conf.rocksdb.writecf.target_file_size_base = ReadableSize::kb(2);
        conf.coprocessor.region_split_size = ReadableSize::kb(512);
        conf.coprocessor.region_bucket_size = ReadableSize::kb(64);
        conf.storage.block_cache.capacity = Some(ReadableSize::kb(16));
        conf.dfs = dfs_config.clone();
        conf.kvengine.ia.segment_size = SEGMENT_SIZE;
        conf.kvengine.ia.freq_update_interval = ReadableDuration(FREQ_UPDATE_INTERVAL);
        conf.kvengine.ia.mem_cap = AbsoluteOrPercentSize::Abs(ReadableSize::kb(64));
        conf.kvengine.ia.disk_cap = AbsoluteOrPercentSize::Abs(ReadableSize::kb(1024));
        conf.kvengine.ia.ia_to_standard_transition_max_regions = 1;
        conf.kvengine.block_cache_type = BlockCacheType::Quick;
        conf.security = security_config.clone();
    })
    .pd(pd_wrapper)
    .build();
    cluster.start_schema_manager(alloc_node_id());

    let dfs = cluster.get_dfs().unwrap();
    let keyspace_id = dfs.get_runtime().block_on(cluster.create_keyspace(
        &CreateKeyspaceOptions {
            table_count: 2,
            ..Default::default()
        },
        Duration::from_secs(10),
    ));
    let mut table_ids = cluster
        .keyspace_manager()
        .get_keyspace_meta(keyspace_id)
        .unwrap()
        .get_all_available_tables();
    table_ids.sort_unstable();
    assert_eq!(table_ids.len(), 2);

    let kvengine = cluster.get_kvengine(node_id);
    assert!(kvengine.is_ia_enabled());
    let pd_client = cluster.get_pd_client();
    let mut client = cluster.new_client();
    let keyspace_prefix = ApiV2::get_keyspace_prefix_by_id(keyspace_id);

    let db_id = 5;
    let mut tables = None;
    let mut schema_version = 10;
    let mut update_schema =
        |client: &mut ClusterClient, table_id: i64, sc_spec: StorageClassSpec| {
            let kv_pairs = generate_storage_class_schema_data_for_test(
                keyspace_id,
                db_id,
                table_id,
                None,
                None,
                schema_version,
                sc_spec,
                &mut tables,
            )
            .unwrap();
            put_kv_pairs(client, kv_pairs);
            schema_version += 1;
        };

    for &table_id in &table_ids {
        client.put_kv(
            0..200,
            |i: usize| i_to_row_key(&keyspace_prefix, table_id, i),
            i_to_val,
        );
        client.put_kv(
            200..400,
            |i: usize| i_to_row_key(&keyspace_prefix, table_id, i),
            i_to_val,
        );
    }
    client.verify_data_with_ref_store();
    must_wait(
        || {
            table_ids.iter().all(|&table_id| {
                let shard_id = table_region_id(pd_client.as_ref(), &keyspace_prefix, table_id);
                let Some(shard) = kvengine.get_shard(shard_id) else {
                    return false;
                };
                let (sst_file_ids, _) = shard.get_local_sst_files();
                !sst_file_ids.is_empty()
            })
        },
        10,
        || "failed to get local files before storage class transition".to_string(),
    );

    let sc_spec_ia = StorageClassSpec::from(StorageClass::Ia);
    for &table_id in &table_ids {
        update_schema(&mut client, table_id, sc_spec_ia.clone());
    }
    must_wait(
        || {
            tables_have_ia_files(
                &kvengine,
                pd_client.as_ref(),
                &keyspace_prefix,
                &table_ids,
                &sc_spec_ia,
            )
        },
        20,
        || "failed to transition both table regions to IA".to_string(),
    );
    client.verify_data_with_ref_store();

    let inflight_base = ENGINE_STORAGE_CLASS_TRANSITION_REGION_INFLIGHT.get();
    let pending_base = ENGINE_STORAGE_CLASS_TRANSITION_REGION_PENDING.get();
    let pause_transition_prepare =
        FailpointGuard::new().cfg("before_load_ia_to_standard_transition_file", "pause");

    for &table_id in &table_ids {
        update_schema(&mut client, table_id, StorageClass::Standard.into());
    }

    must_wait(
        || {
            let inflight = ENGINE_STORAGE_CLASS_TRANSITION_REGION_INFLIGHT.get() - inflight_base;
            let pending = ENGINE_STORAGE_CLASS_TRANSITION_REGION_PENDING.get() - pending_base;
            inflight == 1 && pending == 1
        },
        20,
        || {
            format!(
                "storage class transition did not hit pending queue, inflight_delta={}, pending_delta={}",
                ENGINE_STORAGE_CLASS_TRANSITION_REGION_INFLIGHT.get() - inflight_base,
                ENGINE_STORAGE_CLASS_TRANSITION_REGION_PENDING.get() - pending_base,
            )
        },
    );

    // Once the first transition prepare resumes and applies, the schema runner
    // must immediately move the saved pending region into the freed slot.
    drop(pause_transition_prepare);
    must_wait(
        || {
            ENGINE_STORAGE_CLASS_TRANSITION_REGION_INFLIGHT.get() == inflight_base
                && ENGINE_STORAGE_CLASS_TRANSITION_REGION_PENDING.get() == pending_base
                && tables_are_standard(&kvengine, pd_client.as_ref(), &keyspace_prefix, &table_ids)
        },
        20,
        || {
            format!(
                "failed to drain queued storage class transitions, inflight_delta={}, pending_delta={}",
                ENGINE_STORAGE_CLASS_TRANSITION_REGION_INFLIGHT.get() - inflight_base,
                ENGINE_STORAGE_CLASS_TRANSITION_REGION_PENDING.get() - pending_base,
            )
        },
    );
    client.verify_data_with_ref_store();

    cluster.stop();
    oss.shutdown();
}

#[test]
fn test_storage_class_transition_low_space_keeps_region_pending() {
    let node_id = alloc_node_id();
    let (_temp_dir, mut oss, dfs_config) =
        prepare_dfs("test_storage_class_transition_low_space_keeps_region_pending");
    let security_config = new_security_config();
    let pd_wrapper = PdWrapper::new_test(1, &security_config, None);
    let mut cluster = ServerClusterBuilder::new(vec![node_id], |_, conf: &mut TikvConfig| {
        conf.rocksdb.writecf.write_buffer_size = ReadableSize::kb(1);
        conf.rocksdb.writecf.block_size = ReadableSize(512);
        conf.rocksdb.writecf.target_file_size_base = ReadableSize::kb(2);
        conf.coprocessor.region_split_size = ReadableSize::kb(512);
        conf.coprocessor.region_bucket_size = ReadableSize::kb(64);
        conf.storage.block_cache.capacity = Some(ReadableSize::kb(16));
        conf.dfs = dfs_config.clone();
        conf.kvengine.ia.segment_size = SEGMENT_SIZE;
        conf.kvengine.ia.freq_update_interval = ReadableDuration(FREQ_UPDATE_INTERVAL);
        conf.kvengine.ia.mem_cap = AbsoluteOrPercentSize::Abs(ReadableSize::kb(64));
        conf.kvengine.ia.disk_cap = AbsoluteOrPercentSize::Abs(ReadableSize::kb(1024));
        conf.kvengine.ia.ia_to_standard_transition_max_regions = 1;
        conf.kvengine.block_cache_type = BlockCacheType::Quick;
        conf.security = security_config.clone();
    })
    .pd(pd_wrapper)
    .build();
    cluster.start_schema_manager(alloc_node_id());

    let dfs = cluster.get_dfs().unwrap();
    let keyspace_id = dfs.get_runtime().block_on(cluster.create_keyspace(
        &CreateKeyspaceOptions {
            table_count: 1,
            ..Default::default()
        },
        Duration::from_secs(10),
    ));
    let table_ids = cluster
        .keyspace_manager()
        .get_keyspace_meta(keyspace_id)
        .unwrap()
        .get_all_available_tables();
    assert_eq!(table_ids.len(), 1);
    let table_id = table_ids[0];

    let kvengine = cluster.get_kvengine(node_id);
    assert!(kvengine.is_ia_enabled());
    let pd_client = cluster.get_pd_client();
    let mut client = cluster.new_client();
    let keyspace_prefix = ApiV2::get_keyspace_prefix_by_id(keyspace_id);

    let db_id = 5;
    let mut tables = None;
    let mut schema_version = 10;
    let mut update_schema = |client: &mut ClusterClient, sc_spec: StorageClassSpec| {
        let kv_pairs = generate_storage_class_schema_data_for_test(
            keyspace_id,
            db_id,
            table_id,
            None,
            None,
            schema_version,
            sc_spec,
            &mut tables,
        )
        .unwrap();
        put_kv_pairs(client, kv_pairs);
        schema_version += 1;
    };

    client.put_kv(
        0..200,
        |i: usize| i_to_row_key(&keyspace_prefix, table_id, i),
        i_to_val,
    );
    client.put_kv(
        200..400,
        |i: usize| i_to_row_key(&keyspace_prefix, table_id, i),
        i_to_val,
    );
    client.verify_data_with_ref_store();

    let sc_spec_ia = StorageClassSpec::from(StorageClass::Ia);
    update_schema(&mut client, sc_spec_ia.clone());
    must_wait(
        || {
            tables_have_ia_files(
                &kvengine,
                pd_client.as_ref(),
                &keyspace_prefix,
                &table_ids,
                &sc_spec_ia,
            )
        },
        20,
        || "failed to transition the table region to IA".to_string(),
    );
    client.verify_data_with_ref_store();

    let inflight_base = ENGINE_STORAGE_CLASS_TRANSITION_REGION_INFLIGHT.get();
    let pending_base = ENGINE_STORAGE_CLASS_TRANSITION_REGION_PENDING.get();
    let low_space_base = ENGINE_STORAGE_CLASS_TRANSITION_REGION_FINISHED
        .with_label_values(&["low_space"])
        .get();
    let low_space_guard = FailpointGuard::new().cfg("engine_is_low_space", "return");

    update_schema(&mut client, StorageClass::Standard.into());
    must_wait(
        || {
            ENGINE_STORAGE_CLASS_TRANSITION_REGION_INFLIGHT.get() == inflight_base
                && ENGINE_STORAGE_CLASS_TRANSITION_REGION_PENDING.get() == pending_base + 1
                && ENGINE_STORAGE_CLASS_TRANSITION_REGION_FINISHED
                    .with_label_values(&["low_space"])
                    .get()
                    > low_space_base
        },
        20,
        || {
            format!(
                "low-space transition was not kept pending, inflight_delta={}, pending_delta={}, low_space_delta={}",
                ENGINE_STORAGE_CLASS_TRANSITION_REGION_INFLIGHT.get() - inflight_base,
                ENGINE_STORAGE_CLASS_TRANSITION_REGION_PENDING.get() - pending_base,
                ENGINE_STORAGE_CLASS_TRANSITION_REGION_FINISHED
                    .with_label_values(&["low_space"])
                    .get()
                    - low_space_base,
            )
        },
    );

    drop(low_space_guard);
    update_schema(&mut client, StorageClass::Standard.into());
    must_wait(
        || {
            ENGINE_STORAGE_CLASS_TRANSITION_REGION_INFLIGHT.get() == inflight_base
                && ENGINE_STORAGE_CLASS_TRANSITION_REGION_PENDING.get() == pending_base
                && tables_are_standard(&kvengine, pd_client.as_ref(), &keyspace_prefix, &table_ids)
        },
        20,
        || {
            format!(
                "failed to drain low-space pending transition, inflight_delta={}, pending_delta={}",
                ENGINE_STORAGE_CLASS_TRANSITION_REGION_INFLIGHT.get() - inflight_base,
                ENGINE_STORAGE_CLASS_TRANSITION_REGION_PENDING.get() - pending_base,
            )
        },
    );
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

fn table_region_id<Pd: PdClient>(pd_client: &Pd, keyspace_prefix: &[u8], table_id: i64) -> u64 {
    let row_key = i_to_row_key(keyspace_prefix, table_id, 0);
    pd_client
        .get_region(&encode_bytes(&row_key))
        .unwrap()
        .get_id()
}

fn tables_have_ia_files<Pd: PdClient>(
    kvengine: &kvengine::Engine,
    pd_client: &Pd,
    keyspace_prefix: &[u8],
    table_ids: &[i64],
    sc_spec_ia: &StorageClassSpec,
) -> bool {
    table_ids.iter().all(|&table_id| {
        let shard_id = table_region_id(pd_client, keyspace_prefix, table_id);
        let Some(shard) = kvengine.get_shard(shard_id) else {
            return false;
        };
        if shard.get_schema_file().is_none() || !shard.storage_class_spec_equals(sc_spec_ia) {
            return false;
        }
        let (_, sst_ia_file_ids) = shard.get_local_sst_files();
        !sst_ia_file_ids.is_empty()
    })
}

fn tables_are_standard<Pd: PdClient>(
    kvengine: &kvengine::Engine,
    pd_client: &Pd,
    keyspace_prefix: &[u8],
    table_ids: &[i64],
) -> bool {
    table_ids.iter().all(|&table_id| {
        let shard_id = table_region_id(pd_client, keyspace_prefix, table_id);
        let Some(shard) = kvengine.get_shard(shard_id) else {
            return false;
        };
        if shard.get_schema_file().is_some() || shard.get_property(STORAGE_CLASS_KEY).is_some() {
            return false;
        }
        let (_, sst_ia_file_ids) = shard.get_local_sst_files();
        sst_ia_file_ids.is_empty()
    })
}
