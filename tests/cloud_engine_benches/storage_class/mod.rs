// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

mod util;

use criterion::{black_box, Bencher, Criterion};
use futures::executor::block_on;
use pd_client::PdClient;
use test_cloud_server::ServerCluster;
use tikv::storage::Scanner;
use tikv_util::{config::ReadableSize, info};

use crate::util::*;

const PUT_BATCH_SIZE: usize = 10;
const MEM_TABLE_SIZE: usize = 256;
const BLOCK_SIZE: usize = 256;

fn cloud_store_async_scan(b: &mut Bencher<'_>, options: &(usize, bool)) {
    test_util::init_log_for_test();

    let (data_count, use_async) = (options.0, options.1);

    let node_id = alloc_node_id();
    let cluster = ServerCluster::new(vec![node_id], |_, conf| {
        conf.enable_inner_key_offset = true;
        conf.rocksdb.writecf.write_buffer_size = ReadableSize(MEM_TABLE_SIZE as u64);
        conf.rocksdb.writecf.block_size = ReadableSize(BLOCK_SIZE as u64);
    });
    let mut client = cluster.new_client();

    for i in (0..data_count).step_by(PUT_BATCH_SIZE) {
        client.put_kv(
            i * PUT_BATCH_SIZE..(i + 1) * PUT_BATCH_SIZE,
            i_to_key,
            i_to_val,
        );
    }

    let region_id = client.get_region_id("x123".as_bytes());
    let engine = cluster.get_kvengine(node_id);

    let stats = engine.get_shard_stat(region_id);
    info!("shard stats"; "data_count" => data_count, "use_async" => use_async, "stats" => ?stats);

    let snap = engine.get_snap_access(region_id).unwrap();
    let read_ts = block_on(cluster.get_pd_client().get_tso())
        .unwrap()
        .into_inner();
    b.iter(|| {
        let mut scanner = new_scanner(&snap, false, read_ts);
        if use_async {
            block_on(async move {
                while let Some((k, v)) = scanner.next_async().await.unwrap() {
                    black_box((k, v));
                }
            });
        } else {
            while let Some((k, v)) = scanner.next().unwrap() {
                black_box((k, v));
            }
        }
    })
}

fn bench_cloud_store_async(c: &mut Criterion) {
    let mut group = c.benchmark_group("cloud_store_async");
    for data_count in [10, 100, 1000, 10000] {
        for use_async in [false, true] {
            group.bench_with_input(
                format!("cloud_store_async/{}/async:{}", data_count, use_async),
                &(data_count, use_async),
                cloud_store_async_scan,
            );
        }
    }
}

fn main() {
    let mut criterion = Criterion::default().configure_from_args();
    bench_cloud_store_async(&mut criterion);
    criterion.final_summary();
}
