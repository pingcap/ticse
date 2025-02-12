// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

//! Test cases ref: src/storage/mod.rs, mod tests

use std::{assert_matches::assert_matches, time::Duration};

use bytes::Bytes;
use futures::executor::block_on;
use kvengine::ia::util::IaConfig;
use kvproto::kvrpcpb;
use rstest::rstest;
use schema::schema::StorageClass;
use test_cloud_server::{
    alloc_node_id_vec,
    client::{ClusterClientOptions, Error as ClientError, TxnMutations, TxnWriteMethod},
    keyspace::{make_row_key, CreateKeyspaceOptions},
    must_wait,
    util::Mutation,
    MajorCompactionTarget, ServerClusterBuilder, ServerClusterExt,
};
use test_util::init_log_for_test;
use tikv_client::TransactionOptions;
use tikv_util::{config::ReadableSize, info, time::Instant};

use crate::random_value;

const DATA_COUNT: usize = 500;
const TXN_FILE_MAX_CHUNK_SIZE: usize = 1024;

#[rstest]
#[case(false, TxnWriteMethod::Normal)]
#[case::ia(true, TxnWriteMethod::Normal)]
#[case::txn_file(true, TxnWriteMethod::FileBased)]
fn test_get_put(#[case] enable_ia: bool, #[case] write_method: TxnWriteMethod) {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _enter = rt.enter();

    let (cluster, keyspace_id, table_id) = prepare_cluster(enable_ia);
    let gen_key = i_to_key(keyspace_id, table_id);

    let mut client = cluster.new_client_opt(ClusterClientOptions {
        txn_file_max_chunk_size: Some(TXN_FILE_MAX_CHUNK_SIZE),
        ..Default::default()
    });

    let key = Bytes::from(gen_key(100));
    let val = Bytes::from("v100");

    let ts0 = client.get_ts().into_inner();
    let v0 = client.get_key_version(&key, ts0).unwrap().unwrap();

    let start_ts = client.get_ts();
    let mutation = make_put(key.clone(), val.clone());
    let txn_muts = block_on(TxnMutations::build(
        vec![mutation.clone()],
        write_method,
        client.txn_file_helper(),
    ))
    .unwrap();
    client
        .kv_prewrite(key.clone(), None, txn_muts.clone(), start_ts)
        .unwrap();
    let commit_ts = client.get_ts();

    // "get" advance the min_commit_ts.
    let ts2 = client.get_ts().into_inner();
    let v = client.get_key_version(&key, ts2).unwrap();
    assert_eq!(v.as_ref(), Some(&v0));

    let new_commit_ts = client
        .kv_commit(txn_muts.clone(), start_ts, commit_ts)
        .unwrap();
    assert!(new_commit_ts > commit_ts);

    let v = client.get_key_version(&key, ts2).unwrap();
    assert_eq!(v.as_ref(), Some(&v0));
    let v = client
        .get_key_version(&key, new_commit_ts.into_inner())
        .unwrap();
    assert_eq!(v.as_deref(), Some(val.as_ref()));

    client.put_kv_in_ref_store(vec![mutation]);
    client.verify_data_with_ref_store();
}

#[rstest]
#[case(false)]
#[case::ia(true)]
fn test_scan(#[case] enable_ia: bool) {
    let (cluster, ..) = prepare_cluster(enable_ia);

    let client = cluster.new_client();
    let ref_store = client.ref_store();
    let ref_store = ref_store.lock().unwrap();

    let task = async {
        let mut txn_client = cluster.new_txn_client().await;
        let cnt = txn_client
            .verify_data_by_scan(&ref_store, None)
            .await
            .unwrap();
        assert_eq!(cnt, DATA_COUNT);
    };

    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(task);
}

#[rstest]
#[case(false)]
#[case::ia(true)]
fn test_batch_get(#[case] enable_ia: bool) {
    let (cluster, keyspace_id, table_id) = prepare_cluster(enable_ia);
    let gen_key = i_to_key(keyspace_id, table_id);

    let client = cluster.new_client();
    let ref_store = client.ref_store();
    let ref_store = ref_store.lock().unwrap();
    let keys = vec![gen_key(0), gen_key(100), gen_key(200)];
    let values = keys
        .iter()
        .map(|k| ref_store.get(k.as_slice()).cloned().unwrap().unwrap())
        .collect::<Vec<_>>();
    drop(ref_store);

    let task = async {
        let txn_client = cluster.new_txn_client().await;
        let start_ts = txn_client.current_timestamp().await.unwrap();
        let mut snapshot = txn_client.snapshot(start_ts, TransactionOptions::default().read_only());
        let kvs = snapshot.batch_get(keys.clone()).await.unwrap();
        let mut cnt = 0;
        for (i, kv) in kvs.enumerate() {
            assert_eq!(kv.key(), keys[i].as_ref());
            assert_eq!(kv.value(), &values[i]);
            cnt += 1;
        }
        assert_eq!(cnt, keys.len());
    };

    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(task);
}

#[rstest]
#[case(false, TxnWriteMethod::Normal)]
#[case::ia(true, TxnWriteMethod::Normal)]
#[case::txn_file(true, TxnWriteMethod::FileBased)]
fn test_write_conflict(#[case] enable_ia: bool, #[case] write_method: TxnWriteMethod) {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _enter = rt.enter();

    let (cluster, keyspace_id, table_id) = prepare_cluster(enable_ia);
    let gen_key = i_to_key(keyspace_id, table_id);

    let mut client = cluster.new_client_opt(ClusterClientOptions {
        txn_file_max_chunk_size: Some(TXN_FILE_MAX_CHUNK_SIZE),
        ..Default::default()
    });

    let key = Bytes::from(gen_key(100));
    let val = Bytes::from("v100");

    let ts0 = client.get_ts();

    let mutation = make_put(key.clone(), val.clone());
    let txn_muts = block_on(TxnMutations::build(
        vec![mutation.clone()],
        write_method,
        client.txn_file_helper(),
    ))
    .unwrap();
    let start_ts = client.get_ts();
    client
        .kv_prewrite(key.clone(), None, txn_muts.clone(), start_ts)
        .unwrap();
    let commit_ts = client.get_ts();
    client
        .kv_commit(txn_muts.clone(), start_ts, commit_ts)
        .unwrap();

    let err = client
        .kv_prewrite(key.clone(), None, txn_muts.clone(), ts0)
        .unwrap_err();
    assert_matches!(err, ClientError::WriteConflict { .. });

    client.put_kv_in_ref_store(vec![mutation]);
    client.verify_data_with_ref_store();
}

#[rstest]
#[case(false, TxnWriteMethod::Normal)]
#[case::ia(true, TxnWriteMethod::Normal)]
#[case::txn_file(true, TxnWriteMethod::FileBased)]
fn test_insert(#[case] enable_ia: bool, #[case] write_method: TxnWriteMethod) {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _enter = rt.enter();

    let (cluster, keyspace_id, table_id) = prepare_cluster(enable_ia);
    let gen_key = i_to_key(keyspace_id, table_id);

    let mut client = cluster.new_client_opt(ClusterClientOptions {
        txn_file_max_chunk_size: Some(TXN_FILE_MAX_CHUNK_SIZE),
        ..Default::default()
    });

    {
        let key = Bytes::from(gen_key(100));
        let val = Bytes::from("v100");
        let mutation = make_insert(key.clone(), val.clone());
        let txn_muts = block_on(TxnMutations::build(
            vec![mutation.clone()],
            write_method,
            client.txn_file_helper(),
        ))
        .unwrap();
        let err = client
            .kv_prewrite(key.clone(), None, txn_muts, client.get_ts())
            .unwrap_err();
        assert_matches!(err, ClientError::AlreadyExist { .. });
    }

    {
        let key = Bytes::from(gen_key(1000));
        let val = Bytes::from("v1000");
        let mutation = make_insert(key.clone(), val.clone());
        let txn_muts = block_on(TxnMutations::build(
            vec![mutation.clone()],
            write_method,
            client.txn_file_helper(),
        ))
        .unwrap();
        let start_ts = client.get_ts();
        client
            .kv_prewrite(key.clone(), None, txn_muts.clone(), start_ts)
            .unwrap();
        client
            .kv_commit(txn_muts.clone(), start_ts, client.get_ts())
            .unwrap();

        client.put_kv_in_ref_store(vec![mutation]);
    }

    client.verify_data_with_ref_store();
}

fn prepare_cluster(
    enable_ia: bool,
) -> (
    ServerClusterExt,
    u32, // keyspace_id
    i64, // table_id
) {
    init_log_for_test();
    let node_ids = alloc_node_id_vec(3);
    let cluster = ServerClusterBuilder::new(node_ids, |_, conf| {
        conf.enable_inner_key_offset = true;
        conf.rocksdb.writecf.write_buffer_size = ReadableSize(1024);
        conf.rocksdb.writecf.block_size = ReadableSize(256);
        conf.rocksdb.writecf.target_file_size_base = ReadableSize(2048);
        if enable_ia {
            conf.kvengine.ia = IaConfig {
                mem_cap: (64 * 1024).into(),
                disk_cap: (1024 * 1024).into(),
                segment_size: 1024,
                ..Default::default()
            }
        }
    })
    .pd_server_cnt(1)
    .tikv_worker_cnt(1)
    .build_ext();

    let ks_opts = CreateKeyspaceOptions {
        table_count: 1,
        storage_class_fn: Box::new(move |_| {
            if enable_ia {
                StorageClass::Ia
            } else {
                StorageClass::default()
            }
        }),
        ..Default::default()
    };
    let keyspace_id = block_on(cluster.create_keyspace(&ks_opts, Duration::from_secs(10)));

    let ks_meta = cluster
        .keyspace_manager()
        .get_keyspace_meta(keyspace_id)
        .unwrap();
    let table_id = ks_meta.get_all_available_tables()[0];
    drop(ks_meta);
    let table_key = make_row_key(keyspace_id, table_id, &[]);
    cluster.wait_region_replicated(&table_key, 3);

    // Put base data to generate level 1+ tables.
    let mut client = cluster.new_client();
    client.put_kv(
        0..(DATA_COUNT - 100),
        i_to_key(keyspace_id, table_id),
        i_to_value(64),
    );
    cluster.request_major_compaction(
        MajorCompactionTarget::Table {
            keyspace_id,
            table_id,
        },
        true,
        Duration::from_secs(10),
    );
    let last_retry_time = Instant::now_coarse();
    must_wait(
        || {
            let Some(shard) = cluster.get_active_shard_by_key(&table_key) else {
                return false;
            };
            let stats = shard.get_stats();
            let ok = stats.is_major_compacted() && shard.new_snap_access().is_sync() != enable_ia;
            if !ok && last_retry_time.saturating_elapsed() >= Duration::from_secs(1) {
                info!("retry major compaction, stats {:?}", stats);
                cluster.request_major_compaction(
                    MajorCompactionTarget::Table {
                        keyspace_id,
                        table_id,
                    },
                    true,
                    Duration::from_secs(10),
                );
            }
            ok
        },
        30,
        || {
            let stats = cluster
                .get_active_shard_by_key(&table_key)
                .map(|x| x.get_stats());
            format!("wait for compacted & async timeout: {:?}", stats)
        },
    );

    // Make mem-tables & L0 data.
    client.put_kv(
        (DATA_COUNT - 200)..(DATA_COUNT),
        i_to_key(keyspace_id, table_id),
        i_to_value(32),
    );

    let (existed, deleted) = client.verify_data_with_ref_store();
    assert_eq!(existed, DATA_COUNT);
    assert_eq!(deleted, 0);
    info!(
        "shard: {:?}",
        cluster
            .get_active_shard_by_key(&table_key)
            .map(|x| x.get_stats())
    );
    (cluster, keyspace_id, table_id)
}

fn i_to_key(keyspace_id: u32, table_id: i64) -> impl Fn(usize) -> Vec<u8> {
    move |i| make_row_key(keyspace_id, table_id, format!("k{i}").as_bytes())
}

fn i_to_value(value_len: usize) -> impl Fn(usize) -> Vec<u8> {
    move |_| random_value(value_len)
}

fn make_put(key: Bytes, value: Bytes) -> Mutation {
    Mutation {
        op: kvrpcpb::Op::Put,
        key,
        value,
    }
}

fn make_insert(key: Bytes, value: Bytes) -> Mutation {
    Mutation {
        op: kvrpcpb::Op::Insert,
        key,
        value,
    }
}
