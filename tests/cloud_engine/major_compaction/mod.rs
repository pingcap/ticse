// Copyright 2023 PingCAP, Inc.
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

use std::time::Duration;

use api_version::ApiV2;
use bytes::BufMut;
use kvengine::{CF_LEVELS, ShardStats, WRITE_CF};
use kvproto::{
    pdpb::CheckPolicy,
    raft_cmdpb::{RaftCmdRequest, RaftRequestHeader},
};
use pd_client::PdClient;
use rfstore::store::CustomBuilder;
use test_cloud_server::{ServerCluster, util::request_major_compact_on_store};
use test_pd_client::PdClientExt;
use tikv_util::{codec::number::NumberEncoder, time::Instant};

use crate::{alloc_node_id, i_to_key_with_keyspace, i_to_val};

#[test]
fn test_major_compaction() {
    let (mut cluster, nodes) = prepare_cluster();
    let mut client = cluster.new_client();
    let pd_client = cluster.get_pd_client();

    // Prepare 2 keyspaces, each has 2 regions, each region has 500 keys.
    let region0 = pd_client.get_all_regions().first().unwrap().clone();
    let keys = vec![
        ApiV2::get_txn_keyspace_prefix(1),
        i_to_key_with_keyspace(1)(500),
        ApiV2::get_txn_keyspace_prefix(2),
        i_to_key_with_keyspace(2)(500),
        ApiV2::get_txn_keyspace_prefix(3),
    ];
    let split_keys = keys
        .into_iter()
        .map(|k| txn_types::Key::from_raw(&k).into_encoded())
        .collect::<Vec<_>>();
    pd_client.must_split_region(region0, CheckPolicy::Usekey, split_keys.clone());
    cluster.wait_pd_region_min_count(split_keys.len() + 1);
    client.put_kv(0..1000, i_to_key_with_keyspace(1), i_to_val);
    client.put_kv(0..1000, i_to_key_with_keyspace(2), i_to_val);
    let ks1_r1 = pd_client.get_region(&split_keys[0]).unwrap();
    let ks1_r2 = pd_client.get_region(&split_keys[1]).unwrap();
    let ks2_r1 = pd_client.get_region(&split_keys[2]).unwrap();
    let ks2_r2 = pd_client.get_region(&split_keys[3]).unwrap();

    flush_memtable(&cluster, &nodes, ks1_r1.get_id());
    flush_memtable(&cluster, &nodes, ks1_r2.get_id());
    flush_memtable(&cluster, &nodes, ks2_r1.get_id());
    flush_memtable(&cluster, &nodes, ks2_r2.get_id());

    let stores = pd_client.get_all_stores(true).unwrap();
    let runtime = new_tokio_runtime();

    // Trigger major compaction on one region.
    for store in &stores {
        let query = format!(
            "major_compact=true&keyspace_id=1&region_id={}",
            ks1_r1.get_id()
        );
        runtime.block_on(request_major_compact_on_store(store, &query, false));
    }

    assert!(wait_for_major_compaction(
        &cluster,
        &nodes,
        ks1_r1.get_id(),
        Duration::from_secs(6)
    ));
    assert!(!major_compacted(&cluster, &nodes, ks1_r2.get_id()));
    assert!(!major_compacted(&cluster, &nodes, ks2_r1.get_id()));
    assert!(!major_compacted(&cluster, &nodes, ks2_r2.get_id()));

    // Trigger major compaction on one keyspace.
    for store in &stores {
        let query = "major_compact=true&keyspace_id=2";
        runtime.block_on(request_major_compact_on_store(store, query, false));
    }
    assert!(wait_for_major_compaction(
        &cluster,
        &nodes,
        ks2_r1.get_id(),
        Duration::from_secs(6)
    ));
    assert!(wait_for_major_compaction(
        &cluster,
        &nodes,
        ks2_r2.get_id(),
        Duration::from_secs(6)
    ));
    assert!(!major_compacted(&cluster, &nodes, ks1_r2.get_id()));

    cluster.stop();
}

#[test]
fn test_major_compaction_with_table_id() {
    let (mut cluster, nodes) = prepare_cluster();
    let mut client = cluster.new_client();
    let pd_client = cluster.get_pd_client();

    // Prepare 1 keyspace with 2 regions split by table id boundary.
    let region0 = pd_client.get_all_regions().first().unwrap().clone();
    let keyspace_id = 1;
    let table_id_1 = 1;
    let table_id_2 = 2;
    let keys = vec![
        ApiV2::get_txn_keyspace_prefix(keyspace_id),
        table_prefix_key(keyspace_id, table_id_2),
        ApiV2::get_txn_keyspace_prefix(keyspace_id + 1),
    ];
    let split_keys = keys
        .into_iter()
        .map(|k| txn_types::Key::from_raw(&k).into_encoded())
        .collect::<Vec<_>>();
    pd_client.must_split_region(region0, CheckPolicy::Usekey, split_keys.clone());
    cluster.wait_pd_region_min_count(split_keys.len() + 1);

    // Write keys for table_id_1. Its region starts from keyspace prefix (not the
    // table prefix), which should still be selected by the status-server
    // /major-compact?table_id=... endpoint.
    client.put_kv(
        0..1000,
        i_to_key_with_keyspace_and_table_id(keyspace_id, table_id_1),
        i_to_val,
    );

    let table_1_region = pd_client.get_region(&split_keys[0]).unwrap();
    let table_2_region = pd_client.get_region(&split_keys[1]).unwrap();

    flush_memtable(&cluster, &nodes, table_1_region.get_id());

    let stores = pd_client.get_all_stores(true).unwrap();
    let runtime = new_tokio_runtime();
    for store in &stores {
        let query = format!(
            "major_compact=true&keyspace_id={}&table_id={}",
            keyspace_id, table_id_1
        );
        runtime.block_on(request_major_compact_on_store(store, query.as_str(), false));
    }

    assert!(wait_for_major_compaction(
        &cluster,
        &nodes,
        table_1_region.get_id(),
        Duration::from_secs(6)
    ));
    assert!(!major_compacted(&cluster, &nodes, table_2_region.get_id()));

    cluster.stop();
}

fn prepare_cluster() -> (ServerCluster, Vec<u16>) {
    let mut nodes = vec![];
    let node_cnt = 3;
    for _ in 0..node_cnt {
        nodes.push(alloc_node_id());
    }
    let cluster = ServerCluster::new(nodes.clone(), |_, _| {});
    cluster.wait_region_replicated(&[], 3);
    cluster.get_pd_client().disable_default_operator();
    (cluster, nodes)
}

fn wait_for_memtable_flush(
    cluster: &ServerCluster,
    node_ids: &[u16],
    region_id: u64,
    timeout: Duration,
) -> bool {
    let mut curr_shard_stats;
    let mut flushed;
    let start = Instant::now_coarse();
    loop {
        curr_shard_stats = node_ids
            .iter()
            .map(|id| cluster.get_kvengine(*id).get_shard_stat(region_id))
            .collect::<Vec<_>>();
        flushed = curr_shard_stats
            .iter()
            .all(|curr| curr.mem_table_size == 0 && curr.mem_table_count == 1);
        if flushed {
            break;
        }
        if start.saturating_elapsed() >= timeout {
            break;
        }
        std::thread::sleep(Duration::from_millis(1000));
    }
    flushed
}

fn flush_memtable(cluster: &ServerCluster, node_ids: &[u16], region_id: u64) {
    let mut client = cluster.new_client();
    let ctx = client.new_rpc_ctx(region_id, b"").unwrap();
    let mut req = RaftCmdRequest::default();
    let mut header = RaftRequestHeader::default();
    header.set_region_id(ctx.get_region_id());
    header.set_peer(ctx.get_peer().clone());
    header.set_region_epoch(ctx.get_region_epoch().clone());
    header.set_term(6);
    req.set_header(header);
    let mut custom_builder = CustomBuilder::new();
    custom_builder.set_switch_mem_table(1);
    req.set_custom_request(custom_builder.build());
    cluster.send_raft_command(req);

    let flushed = wait_for_memtable_flush(cluster, node_ids, region_id, Duration::from_secs(6));
    assert!(flushed);
}

fn wait_for_major_compaction(
    cluster: &ServerCluster,
    node_ids: &[u16],
    region_id: u64,
    timeout: Duration,
) -> bool {
    let mut curr_shard_stats;
    let mut major_compacted;
    let start = Instant::now_coarse();
    loop {
        curr_shard_stats = node_ids
            .iter()
            .map(|id| cluster.get_kvengine(*id).get_shard_stat(region_id))
            .collect::<Vec<_>>();
        major_compacted = curr_shard_stats.iter().all(|curr| {
            let bottom_most_level = curr.cfs[WRITE_CF].levels.last().unwrap();
            curr.mem_table_size == 0
                && curr.mem_table_count == 1
                && curr.l0_table_count == 0
                && bottom_most_level.level == CF_LEVELS[WRITE_CF]
                && bottom_most_level.num_tables != 0
        });
        if major_compacted {
            break;
        }
        if start.saturating_elapsed() >= timeout {
            break;
        }
        std::thread::sleep(Duration::from_millis(200));
    }
    major_compacted
}

fn major_compacted(cluster: &ServerCluster, node_ids: &[u16], region_id: u64) -> bool {
    let curr_shard_stats = node_ids
        .iter()
        .map(|id| cluster.get_kvengine(*id).get_shard_stat(region_id))
        .collect::<Vec<_>>();
    curr_shard_stats.iter().any(ShardStats::is_major_compacted)
}

fn new_tokio_runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap()
}

fn table_prefix_key(keyspace_id: u32, table_id: i64) -> Vec<u8> {
    let mut key = ApiV2::get_txn_keyspace_prefix(keyspace_id);
    key.put_u8(b't');
    key.encode_i64(table_id).unwrap();
    key
}

fn i_to_key_with_keyspace_and_table_id(
    keyspace_id: u32,
    table_id: i64,
) -> impl Fn(usize) -> Vec<u8> {
    move |i: usize| -> Vec<u8> {
        let mut key = table_prefix_key(keyspace_id, table_id);
        key.extend(format!("r{:08}", i).into_bytes());
        key
    }
}
