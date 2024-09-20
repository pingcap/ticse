// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

mod util;

use criterion::{black_box, Bencher, Criterion};
use futures::executor::block_on;
use pd_client::PdClient;
use test_cloud_server::ServerCluster;
use tikv::storage::Scanner;

use crate::util::*;

fn cloud_store_async_scan(b: &mut Bencher<'_>, options: &(usize, bool)) {
    test_util::init_log_for_test();

    let (data_count, use_async) = (options.0, options.1);

    let node_id = alloc_node_id();
    let cluster = ServerCluster::new(vec![node_id], |_, conf| {
        conf.enable_inner_key_offset = true;
    });
    let mut client = cluster.new_client();

    // let keyspace_id_array =
    // api_version::ApiV2::get_keyspace_id("x123".as_bytes()); let keyspace_id =
    // api_version::ApiV2::get_u32_keyspace_id(keyspace_id_array);
    // client.split_keyspace(keyspace_id);

    client.put_kv(0..data_count, i_to_key, i_to_val);

    let region_id = client.get_region_id("x123".as_bytes());
    let engine = cluster.get_kvengine(node_id);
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
    for data_count in [10, 100, 1000] {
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
