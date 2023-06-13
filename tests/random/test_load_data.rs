// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    mem,
    sync::{atomic::Ordering, Arc},
    thread::{sleep, JoinHandle},
    time::Duration,
};

use bytes::{BufMut, BytesMut};
use futures::executor::block_on;
use kvengine::{dfs, dfs::DFSConfig, table::sstable::ZSTD_COMPRESSION};
use load_data::task::{
    LoadDataContext, LoadTaskMsg, LoadTaskScheduler, LoadTaskWorker, TaskContext,
};
use pd_client::PdClient;
use rand::{rngs::ThreadRng, Rng};
use test_cloud_server::{
    client::{RefStore, RequestOptions},
    keyspace::{make_key, ClusterKeyspaceClient, KeyspaceManager},
    try_wait,
};
use tikv_util::{info, time::Instant};
use tokio::runtime::Runtime;

use crate::{i_to_key, i_to_val, LOAD_DATA_COUNTER, TABLE_COUNTER};

const MAX_IN_MEM_SIZE: usize = 10 * 1024; // 10KiB
const COMPRESSION_TYPE: u8 = ZSTD_COMPRESSION;

pub(crate) fn spawn_load_data(
    pd_client: Arc<dyn PdClient>,
    mut client: ClusterKeyspaceClient,
    dfs_conf: DFSConfig,
    keyspace_manager: KeyspaceManager,
    timeout: Duration,
) -> JoinHandle<()> {
    std::thread::spawn(move || {
        let mut rng = rand::thread_rng();
        let runtime = Arc::new(
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(4)
                .enable_all()
                .thread_name("restore-keyspace")
                .build()
                .unwrap(),
        );
        let dfs = Arc::new(kvengine::dfs::S3Fs::new(
            dfs_conf.prefix,
            dfs_conf.s3_endpoint,
            dfs_conf.s3_key_id,
            dfs_conf.s3_secret_key,
            dfs_conf.s3_region,
            dfs_conf.s3_bucket,
        ));

        let start_time = Instant::now();
        while start_time.saturating_elapsed() < timeout {
            let keyspace_id = keyspace_manager.get_uniform_random_keyspace(&mut rng);
            let table_id = keyspace_manager
                .get_keyspace_meta(keyspace_id)
                .unwrap()
                .new_table(false);
            TABLE_COUNTER.fetch_add(1, Ordering::Relaxed);

            do_load_data(
                keyspace_id,
                table_id,
                pd_client.clone(),
                &mut client,
                runtime.clone(),
                dfs.clone(),
                &keyspace_manager,
                &mut rng,
            );

            LOAD_DATA_COUNTER.fetch_add(1, Ordering::Relaxed);
            sleep(Duration::from_secs(rng.gen_range(10..20)));
        }
        info!("load data thread exit");
    })
}

fn do_load_data(
    keyspace_id: u32,
    table_id: i64,
    pd_client: Arc<dyn PdClient>,
    client: &mut ClusterKeyspaceClient,
    runtime: Arc<Runtime>,
    dfs: Arc<dyn dfs::Dfs>,
    keyspace_manager: &KeyspaceManager,
    rng: &mut ThreadRng,
) {
    let temp_dir = tempfile::Builder::new()
        .prefix("load_data")
        .tempdir()
        .unwrap();

    // Init task.
    let start_ts = block_on(pd_client.get_tso()).unwrap().into_inner();
    let commit_ts = block_on(pd_client.get_tso()).unwrap().into_inner();
    let load_data_ctx = LoadDataContext {
        dir: temp_dir.path().to_path_buf(),
        dfs,
        pd: pd_client.clone(),
        runtime,
        max_in_mem_size: MAX_IN_MEM_SIZE,
    };
    let scheduler = init_task(load_data_ctx, start_ts, commit_ts);

    // Put chunks.
    let data_count = rng.gen_range(1..=20) * 1000_usize;
    let data_batch_size = rng.gen_range(1..=10) * 10_usize;
    let (chunk_ids, ref_store) = put_chunks(
        &scheduler,
        keyspace_id,
        table_id,
        data_count,
        data_batch_size,
    );

    {
        let lock = keyspace_manager.get_keyspace_lock(keyspace_id);
        let _guard = lock.lock_for_load_data();

        // Build.
        build(&scheduler, chunk_ids);

        // Cleanup.
        cleanup(&scheduler);

        // Verify the data consistency.
        let verified_count = client
            .verify_data_with_given_ref_store(&ref_store, None, &RequestOptions::default())
            .expect("verify data of load_data failed");
        assert_eq!(verified_count, data_count);

        keyspace_manager.ref_stores().ingest(keyspace_id, ref_store);
        keyspace_manager
            .get_keyspace_meta(keyspace_id)
            .unwrap()
            .get_table(table_id)
            .unwrap()
            .set_available(true);
    }
}

// TODO: eliminate duplicated codes with tests::cloud_engine::load_data.
fn init_task(ctx: LoadDataContext, start_ts: u64, commit_ts: u64) -> LoadTaskScheduler {
    let task_ctx = TaskContext {
        start_ts,
        commit_ts,
        inner_key_off: None,
        key_prefix: vec![],
    };

    let mut worker = LoadTaskWorker::new(ctx, task_ctx);
    let scheduler = worker.get_scheduler();
    std::thread::spawn(move || {
        worker.run();
    });

    assert!(
        !scheduler.is_canceled(),
        "task canceled: {}",
        scheduler.error_msg()
    );
    scheduler
}

fn put_chunks(
    scheduler: &LoadTaskScheduler,
    keyspace_id: u32,
    table_id: i64,
    data_count: usize,
    data_batch_size: usize,
) -> (Vec<u64>, RefStore) {
    let mut chunk_ids =
        Vec::with_capacity((data_count as f64 / data_batch_size as f64).ceil() as usize);
    let mut ref_store = RefStore::default();

    let capacity =
        (2 + make_key(keyspace_id, table_id, &i_to_key(0)).len() + 4 + i_to_val(0).len())
            * data_batch_size;
    for i in (0..data_count).step_by(data_batch_size) {
        let mut buf = BytesMut::with_capacity(capacity);

        for j in 0..data_batch_size {
            let key = make_key(keyspace_id, table_id, &i_to_key(i + j));
            let val = i_to_val(i + j);

            buf.put_u16_le(key.len() as u16);
            buf.put_slice(&key);
            buf.put_u32_le(val.len() as u32);
            buf.put_slice(&val);

            ref_store.put_kv(key, val);
        }

        let chunk_id = i as u64;
        scheduler
            .sender
            .send(LoadTaskMsg::AddChunk {
                chunk_id,
                chunk_data: buf.freeze(),
            })
            .unwrap();

        chunk_ids.push(chunk_id)
    }

    let mut unhandled_chunk_ids = chunk_ids.clone();
    try_wait(
        || {
            assert!(
                !scheduler.is_canceled(),
                "task canceled: {}",
                scheduler.error_msg()
            );
            let mut res = block_on(scheduler.query_unhandled_chunks(unhandled_chunk_ids.clone()));
            unhandled_chunk_ids = mem::take(&mut res);
            unhandled_chunk_ids.is_empty()
        },
        10,
    );

    (chunk_ids, ref_store)
}

fn build(scheduler: &LoadTaskScheduler, chunk_ids: Vec<u64>) {
    scheduler
        .sender
        .send(LoadTaskMsg::Build {
            chunk_ids,
            compression_type: COMPRESSION_TYPE,
        })
        .unwrap();

    try_wait(
        || {
            assert!(
                !scheduler.is_canceled(),
                "task canceled: {}",
                scheduler.error_msg()
            );
            scheduler.is_finished()
        },
        120,
    );
}

fn cleanup(scheduler: &LoadTaskScheduler) {
    scheduler.cancel("deleted".to_string());
    scheduler.sender.send(LoadTaskMsg::Cleanup).unwrap();
}
