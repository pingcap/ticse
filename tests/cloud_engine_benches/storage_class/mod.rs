// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

mod util;

use criterion::{black_box, Bencher, Criterion};
use futures::executor::block_on;
use kvengine::{SnapAccess, WRITE_CF};
use pd_client::PdClient;
use test_cloud_server::{must_wait, ServerCluster};
use tikv::storage::Scanner;
use tikv_util::{config::ReadableSize, info};
use txn_types::Key;

use crate::util::*;

const DATA_COUNT: usize = 10000;

fn main() {
    test_util::init_log_for_test();

    let node_id = alloc_node_id();
    let cluster = ServerCluster::new(vec![node_id], |_, conf| {
        conf.enable_inner_key_offset = false;
        conf.coprocessor.region_split_size = ReadableSize::gb(1); // To prevent split.
    });
    let mut client = cluster.new_client();

    let batch_size = DATA_COUNT / 20;
    for i in (0..DATA_COUNT).step_by(batch_size) {
        client.put_kv(i..i + batch_size, i_to_key, i_to_val);
    }

    let region_id = client.get_region_id(KEY_PREFIX.as_bytes());
    let engine = cluster.get_kvengine(node_id);

    must_wait(
        || {
            let stats = engine.get_shard_stat(region_id);
            let ok = stats.cfs[WRITE_CF]
                .levels
                .iter()
                .any(|lv| lv.num_tables > 0);
            if ok {
                info!("shard stats"; "stats" => ?stats);
            }
            ok
        },
        10,
        || "write cf ln1+ is empty".to_string(),
    );

    let snap = engine.get_snap_access(region_id).unwrap();
    let read_ts = block_on(cluster.get_pd_client().get_tso())
        .unwrap()
        .into_inner();

    let mut criterion = Criterion::default().configure_from_args();
    bench_cloud_store_async(&mut criterion, snap, read_ts);
    criterion.final_summary();
}

fn cloud_store_async_scan(b: &mut Bencher<'_>, options: &(usize, bool, SnapAccess, u64)) {
    let (data_count, use_async, snap, read_ts) = (options.0, options.1, &options.2, options.3);
    let upper_bound = Key::from_raw(&i_to_key(data_count));

    b.iter(|| {
        let mut scanner = new_scanner(snap, false, read_ts, None, Some(upper_bound.clone()));
        if use_async {
            block_on(async move {
                let mut cnt = 0;
                while let Some((k, v)) = scanner.next_async().await.unwrap() {
                    black_box((k, v));
                    cnt += 1;
                }
                assert_eq!(cnt, data_count);
            });
        } else {
            let mut cnt = 0;
            while let Some((k, v)) = scanner.next().unwrap() {
                black_box((k, v));
                cnt += 1;
            }
            assert_eq!(cnt, data_count);
        }
    })
}

fn bench_cloud_store_async(c: &mut Criterion, snap: SnapAccess, read_ts: u64) {
    let mut group = c.benchmark_group("cloud_store_async");
    for data_count in [10, 100, 1000, DATA_COUNT] {
        for use_async in [false, true] {
            group.bench_with_input(
                format!("cloud_store_async/{}/async:{}", data_count, use_async),
                &(data_count, use_async, snap.clone(), read_ts),
                cloud_store_async_scan,
            );
        }
    }
}
