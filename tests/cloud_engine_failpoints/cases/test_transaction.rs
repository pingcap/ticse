// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use kvproto::kvrpcpb::Op;
use test_cloud_server::{alloc_node_id_vec, client::TxnMutations, util::Mutation, ServerCluster};

use crate::cases::i_to_key;

#[test]
fn test_undetermined_write_err() {
    test_util::init_log_for_test();
    let cluster = ServerCluster::new(alloc_node_id_vec(1), |_, _| {});
    cluster.wait_region_replicated(&[], 1);
    let mut client = cluster.new_client();

    let mut mutation = Mutation::default();
    let k1 = i_to_key(1);
    mutation.set_op(Op::Put);
    mutation.set_key(k1.clone());
    mutation.set_value(b"v".to_vec());
    let primary_key = k1;
    let start_ts = client.get_ts();
    let mutations = vec![mutation];

    fail::cfg("applied_cb_return_undetermined_err", "return()").unwrap();
    fail::cfg("undermined_write_error_invoke_callback", "return()").unwrap();
    let err = client
        .kv_prewrite(
            primary_key.to_vec().into(),
            None,
            TxnMutations::from_normal(mutations.clone()),
            start_ts,
        )
        .unwrap_err();
    assert!(err.to_string().contains("Undetermined"));
    fail::remove("applied_cb_return_undetermined_err");
    fail::remove("undermined_write_error_invoke_callback");
}
