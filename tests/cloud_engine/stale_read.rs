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

use futures::executor::block_on;
use kvproto::kvrpcpb::{
    ApiVersion, Context, GetRequest, GetResponse, KeyRange, StoreSafeTsRequest,
};
use pd_client::PdClient;
use test_cloud_server::{ServerCluster, try_wait};
use tikv_util::{config::ReadableDuration, time::Instant};
use txn_types::TimeStamp;

use crate::alloc_node_id_vec;

fn i_to_key(i: usize) -> Vec<u8> {
    format!("xkey_stale_{:03}", i).into_bytes()
}

fn i_to_val(i: usize) -> Vec<u8> {
    format!("val_stale_{:03}", i).into_bytes()
}

// Follower stale read must be served locally by the follower once its safe_ts
// covers read_ts, and must return DataIsNotReady (instead of StaleCommand or a
// ReadIndex to the leader) when read_ts is ahead of safe_ts.
#[test]
fn test_follower_stale_read() {
    test_util::init_log_for_test();
    const DATA_COUNT: usize = 10;

    let node_ids = alloc_node_id_vec(3);
    let mut cluster = ServerCluster::new(node_ids.clone(), |_, conf| {
        conf.resolved_ts.enable = true;
        conf.resolved_ts.advance_ts_interval = ReadableDuration::millis(200);
    });
    let pd_client = cluster.get_pd_client();
    let mut client = cluster.new_client();
    cluster.wait_region_replicated(&[], 3);
    pd_client.disable_default_operator();

    client.put_kv(0..DATA_COUNT, i_to_key, i_to_val);
    let read_ts = client.get_ts().into_inner();

    let region_id = client.get_region_id(&i_to_key(0));
    let (region, leader) = block_on(pd_client.get_region_leader_by_id(region_id))
        .unwrap()
        .unwrap();
    let follower = region
        .get_peers()
        .iter()
        .find(|p| p.get_store_id() != leader.get_store_id())
        .unwrap()
        .clone();
    let kv_client = client.get_kv_client(follower.get_store_id());

    let stale_get = |key: &[u8], ts: u64| -> GetResponse {
        let mut ctx = Context::default();
        ctx.set_api_version(ApiVersion::V2);
        ctx.set_region_id(region_id);
        ctx.set_region_epoch(region.get_region_epoch().clone());
        ctx.set_peer(follower.clone());
        ctx.set_stale_read(true);
        let mut req = GetRequest::default();
        req.set_context(ctx);
        req.set_key(key.to_vec());
        req.set_version(ts);
        kv_client.kv_get(&req).unwrap()
    };

    // A read_ts far in the future is never covered by safe_ts.
    let future_ts =
        TimeStamp::compose(TimeStamp::new(read_ts).physical() + 3600 * 1000, 0).into_inner();
    let resp = stale_get(&i_to_key(0), future_ts);
    assert!(
        resp.get_region_error().has_data_is_not_ready(),
        "{:?}",
        resp
    );
    assert!(!resp.get_region_error().has_stale_command(), "{:?}", resp);

    // Wait for the follower's safe_ts to pass read_ts.
    let start = Instant::now();
    let ok = try_wait(
        || {
            let resp = stale_get(&i_to_key(0), read_ts);
            if resp.has_region_error() {
                assert!(
                    resp.get_region_error().has_data_is_not_ready(),
                    "unexpected region error: {:?}",
                    resp
                );
                return false;
            }
            true
        },
        30,
    );
    assert!(ok, "follower safe_ts never caught up with {}", read_ts);
    tikv_util::info!("follower stale read ready"; "elapsed" => ?start.saturating_elapsed());

    for i in 0..DATA_COUNT {
        let resp = stale_get(&i_to_key(i), read_ts);
        assert!(!resp.has_region_error(), "{:?}", resp);
        assert!(!resp.has_error(), "{:?}", resp);
        assert_eq!(resp.get_value(), i_to_val(i).as_slice());
    }

    // Store-level safe_ts reported to TiDB/client-go must be non-zero now.
    let mut req = StoreSafeTsRequest::default();
    req.set_key_range(KeyRange::default());
    let safe_ts = kv_client.get_store_safe_ts(&req).unwrap().get_safe_ts();
    assert!(
        safe_ts >= read_ts,
        "safe_ts {} < read_ts {}",
        safe_ts,
        read_ts
    );

    cluster.stop();
}
