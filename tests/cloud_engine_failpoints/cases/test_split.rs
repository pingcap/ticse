// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{thread, time::Duration};

use futures::executor::block_on;
use pd_client::PdClient;
use test_cloud_server::{alloc_node_id_vec, ServerCluster};
use tikv_util::codec::bytes::encode_bytes;

use crate::cases::{cfg_notify_once, i_to_key};

#[test]
fn test_split_regions_exceed_limit() {
    test_util::init_log_for_test();

    let on_split_region_cb = "on_split_region_cb";

    let mut cluster = ServerCluster::new(alloc_node_id_vec(3), |_, conf| {
        conf.raft_store.split_region_max_keys = 64;
    });
    cluster.wait_region_replicated(&[], 3);

    let pd_client = cluster.get_pd_client();
    {
        // 65 keys, exceed the limit.
        let split_keys: Vec<Vec<u8>> = (0..65).map(|i| encode_bytes(&i_to_key(i))).collect();
        let (region_ids, percent) =
            block_on(pd_client.split_regions_opt(split_keys, Duration::from_secs(3), 1)).unwrap();
        assert!(region_ids.is_empty());
        assert_eq!(percent, 0);
    }

    // Split to 2 regions.
    {
        block_on(
            pd_client.split_regions_with_retry(
                vec![encode_bytes(&i_to_key(100))],
                Duration::from_secs(60),
            ),
        )
        .unwrap();
        cluster.wait_region_replicated(&i_to_key(100), 3);
    }

    thread::scope(|s| {
        let rx1 = cfg_notify_once(on_split_region_cb).unwrap();
        let pd_cli = pd_client.clone();
        let h1 = s.spawn(move || {
            // 32 keys.
            let split_keys: Vec<Vec<u8>> = (0..32).map(|i| encode_bytes(&i_to_key(i))).collect();
            let region_ids =
                block_on(pd_cli.split_regions_with_retry(split_keys, Duration::from_secs(60)))
                    .unwrap();
            assert!(!region_ids.is_empty());
        });
        let tx1 = rx1.blocking_recv().unwrap();

        {
            // 33 keys, exceed the limit.
            let split_keys: Vec<Vec<u8>> = (200..233).map(|i| encode_bytes(&i_to_key(i))).collect();
            let (region_ids, percent) =
                block_on(pd_client.split_regions_opt(split_keys, Duration::from_secs(3), 1))
                    .unwrap();
            assert!(region_ids.is_empty());
            assert_eq!(percent, 0);
        }

        tx1.send(()).unwrap();
        h1.join().unwrap();
    });

    fail::cfg(on_split_region_cb, "off").unwrap();
    fail::remove(on_split_region_cb);

    cluster.stop();
}
