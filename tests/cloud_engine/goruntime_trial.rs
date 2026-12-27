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

//! The trial reads its settings from the process environment, so these tests
//! need nextest, or a `goruntime_trial` filter with one test thread.

use std::{
    collections::HashMap,
    convert::TryInto,
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    sync::Arc,
    time::Duration,
};

use api_version::ApiV2;
use grpcio::{Channel, ChannelBuilder, EnvBuilder, RpcStatusCode};
use grpcio_health::{HealthClient, ServingStatus, proto::HealthCheckRequest};
use kvengine::{metrics::ENGINE_DEFERRED_READ_MISSES, table::sstable::BlockCacheType};
use kvproto::{
    kvrpcpb::{BatchGetRequest, GetRequest, SplitRegionRequest, UnsafeDestroyRangeRequest},
    tikvpb::TikvClient,
};
use test_cloud_server::{ServerCluster, try_wait};
use tikv::config::TikvConfig;
use tikv_util::{codec::bytes::encode_bytes, config::ReadableSize};

use crate::{alloc_node_id, alloc_node_id_vec, i_to_val, new_destroy_range_req};

fn trial_key(i: usize) -> Vec<u8> {
    format!("x123key_{:03}", i).into_bytes()
}

struct TrialCluster {
    cluster: ServerCluster,
    node_id: u16,
    port: u16,
}

impl TrialCluster {
    fn new(update_conf: impl Fn(&mut TikvConfig)) -> Self {
        let port = free_port_pair();
        std::env::set_var("CSE_READ_TRIAL_PORT", port.to_string());
        let node_id = alloc_node_id();
        let cluster = ServerCluster::new(vec![node_id], |_, conf| update_conf(conf));
        std::env::remove_var("CSE_READ_TRIAL_PORT");
        Self {
            cluster,
            node_id,
            port,
        }
    }

    fn native(&self) -> Channel {
        connect(&self.cluster.get_node_config(self.node_id).server.addr)
    }

    fn tokio(&self) -> Channel {
        connect(&format!("127.0.0.1:{}", self.port))
    }

    fn goruntime(&self) -> Channel {
        connect(&format!("127.0.0.1:{}", self.port + 1))
    }
}

fn connect(addr: &str) -> Channel {
    ChannelBuilder::new(Arc::new(EnvBuilder::new().cq_count(1).build())).connect(addr)
}

fn free_port_pair() -> u16 {
    free_port_pairs(1)[0]
}

/// The first ports of `n` pairs that don't overlap.
fn free_port_pairs(n: usize) -> Vec<u16> {
    let mut held = vec![];
    while held.len() < n {
        let first = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = first.local_addr().unwrap().port();
        if port < 65535 {
            if let Ok(second) = TcpListener::bind(("127.0.0.1", port + 1)) {
                held.push((port, first, second));
            }
        }
    }
    held.iter().map(|(port, ..)| *port).collect()
}

#[test]
fn test_trial_health_check() {
    let mut trial = TrialCluster::new(|_| {});
    let clients = [trial.native(), trial.tokio(), trial.goruntime()].map(HealthClient::new);
    let assert_status = |expected: ServingStatus| {
        for client in &clients {
            let resp = client.check(&HealthCheckRequest::default()).unwrap();
            assert_eq!(resp.get_status(), expected);
        }
    };

    assert_status(ServingStatus::Serving);
    let controller = trial.cluster.get_health_controller(trial.node_id);
    controller.set_is_serving(false);
    assert_status(ServingStatus::NotServing);
    controller.set_is_serving(true);
    assert_status(ServingStatus::Serving);

    let mut unknown = HealthCheckRequest::default();
    unknown.set_service("tikvpb.Tikv".to_owned());
    for client in &clients {
        match client.check(&unknown).unwrap_err() {
            grpcio::Error::RpcFailure(status) => {
                assert_eq!(status.code(), RpcStatusCode::NOT_FOUND);
                assert_eq!(status.message(), "unknown service");
            }
            err => panic!("unexpected error {:?}", err),
        }
    }
    trial.cluster.stop();
}

#[test]
fn test_trial_pool_selection() {
    for (pool, use_tokio, use_go) in [
        ("both", true, true),
        ("tokio", true, false),
        ("goruntime", false, true),
    ] {
        std::env::set_var("CSE_READ_TRIAL_POOL", pool);
        let mut trial = TrialCluster::new(|_| {});
        std::env::remove_var("CSE_READ_TRIAL_POOL");
        for (channel, port, expected) in [
            (trial.tokio(), trial.port, use_tokio),
            (trial.goruntime(), trial.port + 1, use_go),
        ] {
            let listening = TcpStream::connect(("127.0.0.1", port)).is_ok();
            assert_eq!(listening, expected, "pool {} port {}", pool, port);
            if expected {
                let resp = HealthClient::new(channel)
                    .check(&HealthCheckRequest::default())
                    .unwrap();
                assert_eq!(resp.get_status(), ServingStatus::Serving);
            }
        }
        trial.cluster.stop();
    }
}

#[test]
fn test_trial_receive_windows() {
    let window = 3 * 1024 * 1024;
    let mut trial = TrialCluster::new(|conf| {
        conf.server.grpc_stream_initial_window_size = ReadableSize(window);
    });
    for port in [trial.port, trial.port + 1] {
        let mut conn = TcpStream::connect(("127.0.0.1", port)).unwrap();
        conn.set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        // The client preface and an empty SETTINGS frame.
        conn.write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\0\0\0\x04\0\0\0\0\0")
            .unwrap();
        let (mut stream_window, mut connection_window) = (None, None);
        while stream_window.is_none() || connection_window.is_none() {
            let mut head = [0; 9];
            conn.read_exact(&mut head).unwrap();
            let mut body = vec![0; u32::from_be_bytes([0, head[0], head[1], head[2]]) as usize];
            conn.read_exact(&mut body).unwrap();
            let value = |b: &[u8]| u32::from_be_bytes(b.try_into().unwrap()) as u64;
            match head[3] {
                // SETTINGS: find SETTINGS_INITIAL_WINDOW_SIZE.
                4 => {
                    if let Some(entry) = body.chunks(6).find(|entry| entry[..2] == [0, 4]) {
                        stream_window = Some(value(&entry[2..]));
                    }
                }
                // WINDOW_UPDATE raises the connection window from 65,535.
                8 => connection_window = Some(value(&body) + 65_535),
                _ => {}
            }
        }
        assert_eq!(stream_window, Some(window));
        assert_eq!(connection_window, Some(window));
    }
    trial.cluster.stop();
}

#[test]
fn test_trial_split_region() {
    let mut trial = TrialCluster::new(|_| {});
    for (channel, i) in [(trial.tokio(), 200), (trial.goruntime(), 300)] {
        let tikv = TikvClient::new(channel);
        let key = trial_key(i);
        let mut client = trial.cluster.new_client();
        let region_id = client.get_region_id(&key);
        let mut req = SplitRegionRequest::default();
        req.set_context(client.new_rpc_ctx(region_id, &key).unwrap());
        req.mut_split_keys().push(key.clone());

        let resp = tikv.split_region(&req).unwrap();
        assert!(!resp.has_region_error(), "{:?}", resp);
        assert_eq!(resp.get_regions().len(), 2);
        let encoded = encode_bytes(&key);
        assert_eq!(resp.get_regions()[0].get_end_key(), encoded);
        assert_eq!(resp.get_regions()[1].get_start_key(), encoded);

        // The epoch is now stale, so a repeat must report a region error.
        assert!(tikv.split_region(&req).unwrap().has_region_error());
        trial.cluster.wait_keys_split(&trial_key(i - 1), &key);
    }
    trial.cluster.stop();
}

#[test]
fn test_trial_unsafe_destroy_range() {
    let mut trial = TrialCluster::new(|_| {});
    let mut client = trial.cluster.new_client();
    client.split_keyspace(ApiV2::get_u32_keyspace_id_by_key(b"x123").unwrap_or_default());
    client.put_kv(100..500, trial_key, i_to_val);
    let has_data = |prefix: &str| {
        let snap = trial.cluster.get_snap(trial.node_id, b"x123key_");
        snap.has_data_in_prefix(prefix.as_bytes()).unwrap()
    };

    for (channel, prefix) in [
        (trial.tokio(), "x123key_20"),
        (trial.goruntime(), "x123key_30"),
    ] {
        let tikv = TikvClient::new(channel);
        let good = new_destroy_range_req(prefix.as_bytes());
        let refused = [
            (&b""[..], good.get_end_key()),
            (good.get_start_key(), &b""[..]),
            // Not the next prefix, so not a prefix range.
            (good.get_start_key(), &b"x123key_49"[..]),
        ];
        for (start, end) in refused {
            let mut req = UnsafeDestroyRangeRequest::default();
            req.set_start_key(start.to_vec());
            req.set_end_key(end.to_vec());
            match tikv.unsafe_destroy_range(&req).unwrap_err() {
                grpcio::Error::RpcFailure(status) => {
                    assert_eq!(status.code(), RpcStatusCode::INVALID_ARGUMENT)
                }
                err => panic!("unexpected error {:?}", err),
            }
        }
        assert!(has_data(prefix));

        let resp = tikv.unsafe_destroy_range(&good).unwrap();
        assert!(resp.get_error().is_empty(), "{:?}", resp);
        assert!(!resp.has_region_error(), "{:?}", resp);
        assert!(!has_data(prefix));
        assert!(has_data("x123key_40"));
    }
    trial.cluster.stop();
}

fn trial_count(listener: &str, kind: &str) -> u64 {
    prometheus::gather()
        .iter()
        .filter(|family| family.get_name() == "cse_trial_commands_total")
        .flat_map(|family| family.get_metric())
        .filter(|metric| {
            let has = |value| metric.get_label().iter().any(|l| l.get_value() == value);
            has(listener) && has(kind)
        })
        .map(|metric| metric.get_counter().get_value() as u64)
        .sum()
}

#[test]
fn test_trial_raft_messages() {
    test_util::init_log_for_test();
    for pool in ["tokio", "goruntime"] {
        let nodes = alloc_node_id_vec(3);
        let ports: HashMap<u16, u16> = nodes.iter().copied().zip(free_port_pairs(3)).collect();
        // `ServerCluster` gives node N the port 21000 + N.
        let peers: Vec<_> = ports
            .iter()
            .map(|(id, port)| format!("{}:{}", id + 21000, port))
            .collect();
        std::env::set_var("CSE_RAFT_TRIAL_PEERS", peers.join(","));
        std::env::set_var("CSE_RAFT_TRIAL", pool);
        let start = |id: u16, _: &mut TikvConfig| {
            std::env::set_var("CSE_READ_TRIAL_PORT", ports[&id].to_string())
        };
        let mut cluster = ServerCluster::new(nodes.clone(), start);
        cluster.wait_region_replicated(&[], 3);
        let mut client = cluster.new_client();
        client.split_keyspace(ApiV2::get_u32_keyspace_id_by_key(b"x123").unwrap_or_default());
        let replicated = |cluster: &ServerCluster, i: usize| {
            let key = encode_bytes(&trial_key(i));
            let everywhere = || {
                nodes.iter().all(|id| {
                    let snap = cluster.get_snap(*id, &key);
                    snap.has_data_in_prefix(&trial_key(i)).unwrap()
                })
            };
            assert!(try_wait(everywhere, 20), "{} {}", pool, i);
        };
        client.put_kv(100..200, trial_key, i_to_val);
        replicated(&cluster, 199);
        // The leader sends to two followers, and each of them answers it.
        let streams = trial_count(pool, "raft_stream");
        assert!(streams >= 4, "{} {}", pool, streams);

        // A store that comes back has a stream in each direction again.
        cluster.restart_node(nodes[0], Duration::from_secs(1), false, start);
        client.put_kv(200..300, trial_key, i_to_val);
        replicated(&cluster, 299);
        let streams = trial_count(pool, "raft_stream") - streams;
        assert!(streams >= 2, "{} {}", pool, streams);
        cluster.stop();
    }
    for name in [
        "CSE_READ_TRIAL_PORT",
        "CSE_RAFT_TRIAL",
        "CSE_RAFT_TRIAL_PEERS",
    ] {
        std::env::remove_var(name);
    }
}

#[test]
fn test_trial_scheduler_commands() {
    for pool in ["tokio", "goruntime"] {
        std::env::set_var("CSE_SCHED_TRIAL", pool);
        let mut trial = TrialCluster::new(|_| {});
        std::env::remove_var("CSE_SCHED_TRIAL");
        let mut client = trial.cluster.new_client();
        client.split_keyspace(ApiV2::get_u32_keyspace_id_by_key(b"x123").unwrap_or_default());
        let before = trial_count(pool, "scheduler_command");
        client.put_kv(100..200, trial_key, i_to_val);
        // At least one prewrite and one commit.
        let commands = trial_count(pool, "scheduler_command") - before;
        assert!(commands >= 2, "{} {}", pool, commands);
        assert_eq!(client.verify_data_with_ref_store(), (100, 0));
        trial.cluster.stop();
    }
}

/// Every step of a request runs on the trial's workers: Raft messages,
/// commands, the Raft loop and its helpers, apply and the read pool's tasks. A
/// store can stop and come back in that state, and no write is lost.
#[test]
fn test_trial_whole_path() {
    test_util::init_log_for_test();
    for (pool, offset) in [("tokio", 0), ("goruntime", 1)] {
        let nodes = alloc_node_id_vec(3);
        let ports: HashMap<u16, u16> = nodes.iter().copied().zip(free_port_pairs(3)).collect();
        let peers: Vec<_> = ports
            .iter()
            .map(|(id, port)| format!("{}:{}", id + 21000, port))
            .collect();
        std::env::set_var("CSE_RAFT_TRIAL_PEERS", peers.join(","));
        std::env::set_var("CSE_PATH_TRIAL", pool);
        let start = |id: u16, conf: &mut TikvConfig| {
            std::env::set_var("CSE_READ_TRIAL_PORT", ports[&id].to_string());
            // Helpers join a loop that is hardly busy.
            conf.raft_store.aux_worker_count = 2;
            conf.raft_store.main_worker_max_util = 0;
            conf.raft_store.aux_worker_max_util = 1;
        };
        let kinds = ["raft_loop", "apply", "scheduler_command", "pool_read"];
        let counts = || kinds.map(|kind| trial_count(pool, kind));
        let before = counts();
        let mut cluster = ServerCluster::new(nodes.clone(), start);
        cluster.wait_region_replicated(&[], 3);
        let mut client = cluster.new_client();
        client.split_keyspace(ApiV2::get_u32_keyspace_id_by_key(b"x123").unwrap_or_default());
        client.put_kv(100..200, trial_key, i_to_val);
        cluster.restart_node(nodes[0], Duration::from_secs(1), false, start);
        client.put_kv(150..300, trial_key, |i| i_to_val(i + 1));
        // Three loops, and one of them twice. More tasks are helpers.
        let mut rounds = 0;
        while trial_count(pool, "raft_loop") - before[0] <= 4 {
            assert!(rounds < 50, "{} no helper ran", pool);
            rounds += 1;
            client.put_kv(150..300, trial_key, |i| i_to_val(i + 1));
        }
        assert_eq!(client.verify_data_with_ref_store(), (200, 0));

        // The read pool serves a batch get.
        let keys: Vec<_> = (150..300).map(trial_key).collect();
        let region_id = client.get_region_id(&keys[0]);
        let ctx = client.new_rpc_ctx(region_id, &keys[0]).unwrap();
        let mut req = BatchGetRequest::default();
        req.set_context(ctx);
        req.set_keys(keys.into());
        req.set_version(client.get_ts().into_inner());
        // Only the region's leader answers.
        let resp = ports
            .values()
            .map(|port| {
                let tikv = TikvClient::new(connect(&format!("127.0.0.1:{}", port + offset)));
                tikv.kv_batch_get(&req).unwrap()
            })
            .find(|resp| !resp.has_region_error())
            .unwrap();
        assert_eq!(resp.get_pairs().len(), 150);
        for (i, pair) in (150..300).zip(resp.get_pairs()) {
            assert_eq!(pair.get_value(), i_to_val(i + 1));
        }

        for (kind, (before, after)) in kinds.iter().zip(before.iter().zip(counts())) {
            assert!(after > *before, "{} {} {} {}", pool, kind, before, after);
        }
        cluster.stop();
    }
    for name in [
        "CSE_READ_TRIAL_PORT",
        "CSE_PATH_TRIAL",
        "CSE_RAFT_TRIAL_PEERS",
    ] {
        std::env::remove_var(name);
    }
}

/// Commands and point gets on the trial's workers give their thread back while
/// a local file is read, and still see the right data.
#[test]
fn test_trial_deferred_reads() {
    test_util::init_log_for_test();
    for (pool, offset) in [("tokio", 0), ("goruntime", 1)] {
        std::env::set_var("CSE_SCHED_TRIAL", pool);
        std::env::set_var("CSE_DEFER_READS_TRIAL", "1");
        let mut trial = TrialCluster::new(|conf| {
            conf.kvengine.block_cache_type = BlockCacheType::None;
        });
        std::env::remove_var("CSE_SCHED_TRIAL");
        std::env::remove_var("CSE_DEFER_READS_TRIAL");
        let mut client = trial.cluster.new_client();
        client.split_keyspace(ApiV2::get_u32_keyspace_id_by_key(b"x123").unwrap_or_default());
        client.put_kv(100..200, trial_key, i_to_val);
        let region_id = client.get_region_id(&trial_key(100));
        trial.cluster.flush_memtable(region_id).unwrap();
        assert!(
            trial
                .cluster
                .wait_for_memtable_flushed(region_id, Duration::from_secs(20))
        );

        fail::cfg("local_file_page_cache_miss", "return").unwrap();
        let before = ENGINE_DEFERRED_READ_MISSES.get();
        let flushed_ts = client.get_ts().into_inner();
        // Prewrites look for newer versions in the flushed file.
        client.put_kv(100..200, trial_key, |i| i_to_val(i + 1));
        let written = ENGINE_DEFERRED_READ_MISSES.get();
        assert!(written > before, "{} {}", pool, before);
        let tikv = TikvClient::new(connect(&format!("127.0.0.1:{}", trial.port + offset)));
        // The older version is only in the file.
        for i in 100..200 {
            let key = trial_key(i);
            let mut req = GetRequest::default();
            req.set_context(client.new_rpc_ctx(region_id, &key).unwrap());
            req.set_key(key);
            req.set_version(flushed_ts);
            let resp = tikv.kv_get(&req).unwrap();
            assert!(!resp.has_region_error() && !resp.has_error(), "{:?}", resp);
            assert_eq!(resp.get_value(), i_to_val(i));
        }
        assert!(
            ENGINE_DEFERRED_READ_MISSES.get() >= written + 100,
            "{}",
            pool
        );
        assert_eq!(client.verify_data_with_ref_store(), (100, 0));
        fail::remove("local_file_page_cache_miss");
        trial.cluster.stop();
    }
}
