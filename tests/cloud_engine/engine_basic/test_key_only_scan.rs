// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use kvproto::kvrpcpb::ScanRequest;
use protobuf::Message;
use test_cloud_server::ServerCluster;

use crate::alloc_node_id;

fn i_to_key(i: usize) -> Vec<u8> {
    format!("tkey_{:05}", i).into_bytes()
}

#[test]
fn test_kv_scan_key_only_omits_values() {
    let node_id = alloc_node_id();
    let mut cluster = ServerCluster::new(vec![node_id], |_, _| {});
    let mut client = cluster.new_client();
    let value = vec![b'v'; 256 * 1024];
    client.put_kv(0..4, i_to_key, |_| value.clone());
    client.del_kv(1..2, i_to_key);
    let read_ts = client.get_ts().into_inner();
    let region_id = client.get_region_id(&i_to_key(0));
    let context = client.new_rpc_ctx(region_id, &i_to_key(0)).unwrap();
    let rpc = client.get_kv_client(context.get_peer().get_store_id());

    // Exercise the serialized RPC response, including reverse bounds and limits.
    for reverse in [false, true] {
        for limit in [2, 10] {
            let mut request = ScanRequest::default();
            request.set_context(context.clone());
            request.set_start_key(i_to_key(if reverse { 4 } else { 0 }));
            request.set_end_key(i_to_key(if reverse { 0 } else { 4 }));
            request.set_version(read_ts);
            request.set_limit(limit);
            request.set_reverse(reverse);
            let mut expected = vec![i_to_key(0), i_to_key(2), i_to_key(3)];
            if reverse {
                expected.reverse();
            }
            expected.truncate(limit as usize);
            for key_only in [false, true] {
                request.set_key_only(key_only);
                let response = rpc.kv_scan(&request).unwrap();
                assert!(!response.has_region_error(), "{:?}", response);
                assert!(!response.has_error(), "{:?}", response);
                assert_eq!(response.get_pairs().len(), expected.len());
                for (pair, key) in response.get_pairs().iter().zip(&expected) {
                    assert!(!pair.has_error(), "{:?}", pair);
                    assert_eq!(pair.get_key(), key);
                    assert_eq!(
                        pair.get_value(),
                        if key_only { &[] } else { value.as_slice() }
                    );
                }
                if key_only {
                    assert!(response.compute_size() < value.len() as u32);
                }
            }
        }
    }
    cluster.stop();
}
