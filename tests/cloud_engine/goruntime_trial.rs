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
    sync::{Arc, Mutex},
    time::Duration,
};

use api_version::ApiV2;
use futures::{SinkExt, StreamExt, executor::block_on};
use grpcio::{Channel, ChannelBuilder, EnvBuilder, RpcStatusCode, WriteFlags};
use grpcio_health::{HealthClient, ServingStatus, proto::HealthCheckRequest};
use kvengine::{metrics::ENGINE_DEFERRED_READ_MISSES, table::sstable::BlockCacheType};
use kvproto::{
    kvrpcpb::{
        BatchGetRequest, CommitRequest, GetRequest, Mutation, Op, PrewriteRequest,
        SplitRegionRequest, UnsafeDestroyRangeRequest,
    },
    resource_usage_agent::{GroupTagRecordItem, ResourceMeteringPubSubClient},
    tikvpb::{BatchCommandsRequest, BatchCommandsRequestRequest, TikvClient},
};
use pd_client::PdClient;
use test_cloud_server::{ServerCluster, try_wait};
use tikv::{
    config::TikvConfig,
    server::{build_forward_option, config::GrpcCompressionType},
};
use tikv_util::{
    codec::bytes::encode_bytes,
    config::{ReadableDuration, ReadableSize},
    poll_watch::Work,
    shared_cpu::SharedCpu,
    sys::thread::{THREAD_NAME_HASHMAP, process_id, thread_stat},
};

use crate::{
    alloc_node_id, alloc_node_id_vec, i_to_val, new_destroy_range_req,
    shared_workers::{connect_tls, use_tls},
};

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
        // A panic in the store ends the process, and only the log tells why.
        test_util::init_log_for_test();
        Self::without_log(update_conf)
    }

    /// The test's logger blocks the store's threads while others write to it.
    fn without_log(update_conf: impl Fn(&mut TikvConfig)) -> Self {
        let port = free_ports(1)[0];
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

    fn addr(&self) -> String {
        format!("127.0.0.1:{}", self.port)
    }

    fn shared(&self) -> Channel {
        connect(&self.addr())
    }
}

fn connect(addr: &str) -> Channel {
    ChannelBuilder::new(Arc::new(EnvBuilder::new().cq_count(1).build())).connect(addr)
}

fn free_ports(n: usize) -> Vec<u16> {
    let held: Vec<_> = (0..n)
        .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    held.iter()
        .map(|l| l.local_addr().unwrap().port())
        .collect()
}

/// The largest window that HTTP/2 allows.
const CONNECTION_WINDOW: u32 = (1 << 31) - 1;

/// The label of the shared workers in the trial's counters.
const SHARED: &str = "goruntime";

#[test]
fn test_trial_health_check() {
    let mut trial = TrialCluster::new(|_| {});
    let clients = [trial.native(), trial.shared()].map(HealthClient::new);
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
fn test_trial_receive_windows() {
    let window = 3 * 1024 * 1024;
    let mut trial = TrialCluster::new(|conf| {
        conf.server.grpc_stream_initial_window_size = ReadableSize(window);
    });
    let mut conn = TcpStream::connect(("127.0.0.1", trial.port)).unwrap();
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
    assert_eq!(connection_window, Some(CONNECTION_WINDOW as u64));
    trial.cluster.stop();
}

/// What a client sees of a listener's HTTP/2: the first SETTINGS frame, how far
/// the connection's window opens, and the parts of three answers.
struct Wire {
    settings: Vec<(u16, u32)>,
    window: u32,
    answers: Vec<Vec<String>>,
}

fn record_wire(addr: &str) -> Wire {
    let mut conn = TcpStream::connect(addr).unwrap();
    // The listener has said what it has to say if nothing comes for this long.
    conn.set_read_timeout(Some(Duration::from_millis(500)))
        .unwrap();
    // The client preface and an empty SETTINGS frame.
    conn.write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\0\0\0\x04\0\0\0\0\0")
        .unwrap();
    let (mut settings, mut window) = (Vec::new(), 65_535);
    let mut head = [0; 9];
    while conn.read_exact(&mut head).is_ok() {
        let mut body = vec![0; u32::from_be_bytes([0, head[0], head[1], head[2]]) as usize];
        conn.read_exact(&mut body).unwrap();
        let value = |b: &[u8]| u32::from_be_bytes(b.try_into().unwrap());
        match (head[3], head[4]) {
            (4, 0) => settings.extend(
                body.chunks(6)
                    .map(|entry| (u16::from_be_bytes([entry[0], entry[1]]), value(&entry[2..]))),
            ),
            (8, _) => window += value(&body),
            _ => {}
        }
    }
    settings.sort_unstable();

    let runtime = tokio::runtime::Runtime::new().unwrap();
    let answers = runtime.block_on(async {
        let socket = tokio::net::TcpStream::connect(addr).await.unwrap();
        let (mut client, connection) = hyper::client::conn::Builder::new()
            .http2_only(true)
            .handshake::<_, hyper::Body>(socket)
            .await
            .unwrap();
        tokio::spawn(connection);
        let mut answers = Vec::new();
        // One that succeeds, one that this store doesn't have, and no method at all.
        for path in [
            "/tikvpb.Tikv/GetStoreSafeTS",
            "/tikvpb.Tikv/RawGet",
            "/tikvpb.Tikv/Nothing",
        ] {
            let request = http::Request::post(format!("http://{addr}{path}"))
                .header("content-type", "application/grpc")
                .header("te", "trailers")
                .body(hyper::Body::from(vec![0; 5]))
                .unwrap();
            let answer = client.send_request(request).await.unwrap();
            let fields = |part: &str, fields: &http::HeaderMap| {
                let mut lines: Vec<_> = fields
                    .iter()
                    .map(|(name, value)| format!("{part} {name}: {value:?}"))
                    .collect();
                lines.sort_unstable();
                lines
            };
            let (head, mut body) = answer.into_parts();
            let mut lines = vec![format!("status {}", head.status.as_u16())];
            lines.extend(fields("header", &head.headers));
            let mut size = 0;
            while let Some(data) = hyper::body::HttpBody::data(&mut body).await {
                size += data.unwrap().len();
            }
            lines.push(format!("body {size}"));
            let trailers = hyper::body::HttpBody::trailers(&mut body).await.unwrap();
            lines.extend(fields("trailer", &trailers.unwrap_or_default()));
            answers.push(lines);
        }
        answers
    });
    Wire {
        settings,
        window,
        answers,
    }
}

/// A new version of an HTTP/2 library may bring other defaults. A client would
/// see them here.
#[test]
fn test_trial_wire() {
    let mut trial = TrialCluster::new(|_| {});
    let native = &trial.cluster.get_node_config(trial.node_id).server;
    let wires = [native.addr.clone(), trial.addr()].map(|addr| record_wire(&addr));
    for (name, wire) in ["grpcio", SHARED].iter().zip(&wires) {
        println!(
            "wire {name} settings {:?} window {}",
            wire.settings, wire.window
        );
        for answer in &wire.answers {
            println!("wire {name} {}", answer.join(" | "));
        }
    }
    let [grpcio, shared] = wires;
    assert_eq!(shared.answers, grpcio.answers);
    let window = native.grpc_stream_initial_window_size.0 as u32;
    let settings = [
        (3, native.grpc_concurrent_stream as u32), // MAX_CONCURRENT_STREAMS
        (4, window),                               // INITIAL_WINDOW_SIZE
        (5, (4 << 20) - 1),                        // MAX_FRAME_SIZE
        (6, 8 << 10),                              // MAX_HEADER_LIST_SIZE
    ];
    assert_eq!(shared.settings, settings);
    // grpcio raises its stream window as it measures the connection, and has an
    // extension that only its own clients know.
    let fixed = |wire: &Wire| {
        let same = |(id, _): &&(u16, u32)| ![4, 65027].contains(id);
        wire.settings
            .iter()
            .filter(same)
            .copied()
            .collect::<Vec<_>>()
    };
    assert_eq!(fixed(&shared), fixed(&grpcio));
    // grpcio gives way when a call that nobody reads has used up the window. The
    // shared workers have a fixed one, so it must never run out: with the window
    // of a single call, that call would stop all others on the connection.
    assert_eq!(shared.window, CONNECTION_WINDOW);
    trial.cluster.stop();
}

/// More calls than the connection may have streams wait for their turn.
/// Clients that give up on many calls keep their connection.
#[test]
fn test_trial_many_streams() {
    let mut trial = TrialCluster::new(|conf| conf.server.grpc_concurrent_stream = 4);
    let tikv = TikvClient::new(trial.shared());
    let option = || grpcio::CallOption::default().timeout(Duration::from_secs(60));
    let call = || {
        tikv.get_store_safe_ts_async_opt(&Default::default(), option())
            .unwrap()
    };
    let calls: Vec<_> = (0..200).map(|_| call()).collect();
    for answer in block_on(futures::future::join_all(calls)) {
        answer.unwrap();
    }
    trial.cluster.stop();

    // A client may cancel as many calls at once as it may have.
    let limit = 500;
    let mut trial = TrialCluster::new(|conf| conf.server.grpc_concurrent_stream = limit);
    for (name, channel) in [("grpcio", trial.native()), (SHARED, trial.shared())] {
        let tikv = TikvClient::new(channel);
        // The stream ends with an error if the server closes the connection.
        let (_sender, mut receiver) = tikv.batch_commands_opt(option()).unwrap();
        for _ in 0..20 {
            // Dropping a call cancels it. The others must get their answers.
            let mut others = vec![];
            for i in 0..limit {
                let call = tikv
                    .get_store_safe_ts_async_opt(&Default::default(), option())
                    .unwrap();
                if i % 50 == 0 {
                    others.push(call);
                }
            }
            for answer in block_on(futures::future::join_all(others)) {
                answer.unwrap_or_else(|err| panic!("{} {:?}", name, err));
            }
        }
        let ended = futures::FutureExt::now_or_never(receiver.next());
        assert!(ended.is_none(), "{} {:?}", name, ended);
    }
    trial.cluster.stop();
}

/// As in grpcio, a request has no size limit. Tonic's default is 4 MiB.
#[test]
fn test_trial_large_request() {
    let mut trial = TrialCluster::new(|_| {});
    let mut get = GetRequest::default();
    get.set_key(vec![b'x'; 16 << 20]);
    let native = &trial.cluster.get_node_config(trial.node_id).server.addr;
    for addr in [native.clone(), trial.addr()] {
        // The answer repeats the key.
        let channel = ChannelBuilder::new(Arc::new(EnvBuilder::new().cq_count(1).build()))
            .max_receive_message_len(-1)
            .connect(&addr);
        let tikv = TikvClient::new(channel);
        let option = grpcio::CallOption::default().timeout(Duration::from_secs(20));
        tikv.kv_get_opt(&get, option).unwrap();
    }
    trial.cluster.stop();
}

/// A store that stops answers its clients as grpcio's listener does: no call
/// waits for its timeout.
#[test]
fn test_trial_stop_with_calls() {
    let answers = [false, true].map(|shared| {
        let mut trial = TrialCluster::new(|_| {});
        let tikv = TikvClient::new(if shared {
            trial.shared()
        } else {
            trial.native()
        });
        let option = || grpcio::CallOption::default().timeout(Duration::from_secs(120));
        let (_sender, mut receiver) = tikv.batch_commands_opt(option()).unwrap();
        let callers: Vec<_> = (0..4)
            .map(|_| {
                let tikv = tikv.clone();
                std::thread::spawn(move || {
                    let mut answered = 0;
                    loop {
                        match tikv.get_store_safe_ts_opt(&Default::default(), option()) {
                            Ok(_) => answered += 1,
                            Err(grpcio::Error::RpcFailure(status)) => {
                                assert!(answered > 0);
                                return status;
                            }
                            Err(err) => panic!("{:?}", err),
                        }
                    }
                })
            })
            .collect();
        std::thread::sleep(Duration::from_millis(300));
        let stopped = std::time::Instant::now();
        trial.cluster.stop();
        let mut codes: Vec<_> = callers
            .into_iter()
            .map(|caller| caller.join().unwrap().code())
            .collect();
        match block_on(receiver.next()) {
            Some(Err(grpcio::Error::RpcFailure(status))) => codes.push(status.code()),
            end => panic!("{:?}", end),
        }
        assert!(stopped.elapsed() < Duration::from_secs(60));
        println!("wire stop shared {} {:?}", shared, codes);
        codes
    });
    assert_eq!(answers[1], [RpcStatusCode::UNAVAILABLE; 5]);
    assert_eq!(answers[0], answers[1]);
}

#[test]
fn test_trial_split_region() {
    let mut trial = TrialCluster::new(|_| {});
    let i = 200;
    let tikv = TikvClient::new(trial.shared());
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

    let prefix = "x123key_20";
    let tikv = TikvClient::new(trial.shared());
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

/// Sends requests that name another store as their target to each listener.
/// The target is one of the same store's other listeners.
fn check_forwarding(trial: &TrialCluster, connect: fn(&str) -> Channel) {
    let mut client = trial.cluster.new_client();
    client.split_keyspace(ApiV2::get_u32_keyspace_id_by_key(b"x123").unwrap_or_default());
    client.put_kv(100..101, trial_key, i_to_val);
    let key = trial_key(100);
    let mut get = GetRequest::default();
    let region_id = client.get_region_id(&key);
    get.set_context(client.new_rpc_ctx(region_id, &key).unwrap());
    get.set_key(key);
    get.set_version(client.get_ts().into_inner());

    let listeners = [
        (
            "grpcio",
            trial
                .cluster
                .get_node_config(trial.node_id)
                .server
                .addr
                .clone(),
        ),
        (SHARED, trial.addr()),
    ];
    for (from, from_addr) in &listeners {
        let tikv = TikvClient::new(connect(from_addr));
        for (to, to_addr) in listeners.iter().filter(|(to, _)| to != from) {
            let option = || build_forward_option(to_addr).timeout(Duration::from_secs(20));
            let count = |kind| {
                listeners
                    .each_ref()
                    .map(|(name, _)| trial_count(name, kind))
            };
            let (gets, frames) = (count("unary_get"), count("frames"));
            for _ in 0..10 {
                let resp = tikv.kv_get_opt(&get, option()).unwrap();
                assert_eq!(
                    resp.get_value(),
                    i_to_val(100),
                    "{} {} {:?}",
                    from,
                    to,
                    resp
                );
            }
            let (mut sender, mut receiver) = tikv.batch_commands_opt(option()).unwrap();
            for id in 1..=3 {
                let mut req = BatchCommandsRequestRequest::default();
                req.set_get(get.clone());
                let mut batch = BatchCommandsRequest::default();
                batch.set_request_ids(vec![id]);
                batch.set_requests(vec![req].into());
                block_on(sender.send((batch, WriteFlags::default()))).unwrap();
                let mut resp = block_on(receiver.next()).unwrap().unwrap();
                assert_eq!(resp.get_request_ids(), [id]);
                let resp = resp.take_responses().remove(0);
                assert_eq!(resp.get_get().get_value(), i_to_val(100));
            }
            block_on(sender.close()).unwrap();
            assert!(block_on(receiver.next()).is_none(), "{} {}", from, to);

            // Only the target handles them. The grpcio listener doesn't count
            // unary requests.
            let (more_gets, more_frames) = (count("unary_get"), count("frames"));
            for (i, (name, _)) in listeners.iter().enumerate() {
                let here = (name == to) as u64;
                let unary = if *name == "grpcio" { 0 } else { 10 * here };
                assert_eq!(more_gets[i] - gets[i], unary, "{} {} {}", from, to, name);
                assert_eq!(
                    more_frames[i] - frames[i],
                    3 * here,
                    "{} {} {}",
                    from,
                    to,
                    name
                );
            }
        }
        if *from == "grpcio" {
            continue;
        }
        // Nobody listens at the target.
        let closed = format!("127.0.0.1:{}", free_ports(1)[0]);
        match tikv.kv_get_opt(&get, build_forward_option(&closed)) {
            Err(grpcio::Error::RpcFailure(status)) => {
                assert_eq!(status.code(), RpcStatusCode::UNAVAILABLE, "{:?}", status)
            }
            other => panic!("{} {:?}", from, other),
        }
        // A store answers this method itself, wherever it is meant to go.
        tikv.get_store_safe_ts_opt(&Default::default(), build_forward_option(&closed))
            .unwrap();
    }
}

/// Methods that only the grpcio listener has.
fn check_other_methods(trial: &TrialCluster, connect: fn(&str) -> Channel) {
    let closed = format!("127.0.0.1:{}", free_ports(1)[0]);
    let tikv = TikvClient::new(connect(&trial.addr()));
    let resp = tikv.get_health_feedback(&Default::default()).unwrap();
    assert_ne!(resp.get_health_feedback().get_store_id(), 0);
    // The grpcio listener doesn't forward this method either.
    tikv.get_health_feedback_opt(&Default::default(), build_forward_option(&closed))
        .unwrap();
    match tikv.raw_get(&Default::default()).unwrap_err() {
        grpcio::Error::RpcFailure(status) => {
            assert_eq!(status.code(), RpcStatusCode::UNIMPLEMENTED)
        }
        err => panic!("unexpected error {:?}", err),
    }
}

/// A client that accepts everything and compresses what it sends.
fn connect_packed(addr: &str) -> Channel {
    ChannelBuilder::new(Arc::new(EnvBuilder::new().cq_count(1).build()))
        .default_compression_algorithm(grpcio::CompressionAlgorithms::GRPC_COMPRESS_GZIP)
        .default_grpc_min_message_size_to_compress(1)
        .connect(addr)
}

#[test]
fn test_trial_compression() {
    for kind in [GrpcCompressionType::Gzip, GrpcCompressionType::Deflate] {
        let mut trial = TrialCluster::new(|conf| conf.server.grpc_compression_type = kind);
        check_forwarding(&trial, connect_packed);
        check_other_methods(&trial, connect_packed);
        trial.cluster.stop();
    }
}

#[test]
fn test_trial_forwarding() {
    let mut trial = TrialCluster::new(|_| {});
    check_forwarding(&trial, connect);
    check_other_methods(&trial, connect);
    trial.cluster.stop();
}

#[test]
fn test_trial_tls() {
    let mut trial = TrialCluster::new(|conf| use_tls(conf, "tikv-server"));
    let addrs = |trial: &TrialCluster| {
        [
            trial
                .cluster
                .get_node_config(trial.node_id)
                .server
                .addr
                .clone(),
            trial.addr(),
        ]
    };
    let check = |channel| {
        HealthClient::new(channel).check_opt(
            &HealthCheckRequest::default(),
            grpcio::CallOption::default().timeout(Duration::from_secs(10)),
        )
    };
    for addr in &addrs(&trial) {
        let resp = check(connect_tls(addr)).unwrap();
        assert_eq!(resp.get_status(), ServingStatus::Serving, "{}", addr);
        check(connect(addr)).unwrap_err();
    }
    check_forwarding(&trial, connect_tls);
    check_other_methods(&trial, connect_tls);
    trial.cluster.stop();

    // Each listener gives the same answer to a client with another name.
    let mut trial = TrialCluster::new(|conf| use_tls(conf, "tidb"));
    let answers = addrs(&trial).map(|addr| match check(connect_tls(&addr)) {
        Err(grpcio::Error::RpcFailure(status)) => {
            assert_eq!(status.code(), RpcStatusCode::UNAUTHENTICATED, "{}", addr);
            status.message().to_owned()
        }
        other => panic!("{} {:?}", addr, other),
    });
    assert!(answers.iter().all(|a| *a == answers[0]), "{:?}", answers);
    trial.cluster.stop();
}

#[test]
fn test_trial_raft_messages() {
    test_util::init_log_for_test();
    for extra in [false, true] {
        let nodes = alloc_node_id_vec(3);
        let ports: HashMap<u16, u16> = nodes.iter().copied().zip(free_ports(3)).collect();
        // `ServerCluster` gives node N the port 21000 + N.
        let peers: Vec<_> = ports
            .iter()
            .map(|(id, port)| format!("{}:{}", id + 21000, port))
            .collect();
        std::env::set_var("CSE_RAFT_TRIAL_PEERS", peers.join(","));
        std::env::set_var("CSE_RAFT_TRIAL", "on");
        let start = |id: u16, conf: &mut TikvConfig| {
            std::env::set_var("CSE_READ_TRIAL_PORT", ports[&id].to_string());
            if extra {
                use_tls(conf, "tikv-server");
                conf.server.raft_client_grpc_compression_type = GrpcCompressionType::Gzip;
            }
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
            assert!(try_wait(everywhere, 20), "extra {} key {}", extra, i);
        };
        client.put_kv(100..200, trial_key, i_to_val);
        replicated(&cluster, 199);
        // The leader sends to two followers, and each of them answers it.
        let streams = trial_count(SHARED, "raft_stream");
        assert!(streams >= 4, "extra {}: {}", extra, streams);

        // A store that comes back has a stream in each direction again.
        cluster.restart_node(nodes[0], Duration::from_secs(1), false, start);
        client.put_kv(200..300, trial_key, i_to_val);
        replicated(&cluster, 299);
        let streams = trial_count(SHARED, "raft_stream") - streams;
        assert!(streams >= 2, "extra {}: {}", extra, streams);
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
    std::env::set_var("CSE_SCHED_TRIAL", "on");
    let mut trial = TrialCluster::new(|_| {});
    std::env::remove_var("CSE_SCHED_TRIAL");
    let mut client = trial.cluster.new_client();
    client.split_keyspace(ApiV2::get_u32_keyspace_id_by_key(b"x123").unwrap_or_default());
    let before = trial_count(SHARED, "scheduler_command");
    client.put_kv(100..200, trial_key, i_to_val);
    // At least one prewrite and one commit.
    let commands = trial_count(SHARED, "scheduler_command") - before;
    assert!(commands >= 2, "{}", commands);
    assert_eq!(client.verify_data_with_ref_store(), (100, 0));
    trial.cluster.stop();
}

/// Every step of a request runs on the trial's workers: Raft messages,
/// commands, the Raft loop and its helpers, apply and the read pool's tasks. A
/// store can stop and come back in that state, and no write is lost.
#[test]
fn test_trial_whole_path() {
    test_util::init_log_for_test();
    let nodes = alloc_node_id_vec(3);
    let ports: HashMap<u16, u16> = nodes.iter().copied().zip(free_ports(3)).collect();
    let peers: Vec<_> = ports
        .iter()
        .map(|(id, port)| format!("{}:{}", id + 21000, port))
        .collect();
    std::env::set_var("CSE_RAFT_TRIAL_PEERS", peers.join(","));
    std::env::set_var("CSE_PATH_TRIAL", "on");
    let start = |id: u16, conf: &mut TikvConfig| {
        std::env::set_var("CSE_READ_TRIAL_PORT", ports[&id].to_string());
        // Helpers join a loop that is hardly busy.
        conf.raft_store.aux_worker_count = 2;
        conf.raft_store.main_worker_max_util = 0;
        conf.raft_store.aux_worker_max_util = 1;
    };
    let kinds = ["raft_loop", "apply", "scheduler_command", "pool_read"];
    let counts = || kinds.map(|kind| trial_count(SHARED, kind));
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
    while trial_count(SHARED, "raft_loop") - before[0] <= 4 {
        assert!(rounds < 50, "no helper ran");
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
            let tikv = TikvClient::new(connect(&format!("127.0.0.1:{}", port)));
            tikv.kv_batch_get(&req).unwrap()
        })
        .find(|resp| !resp.has_region_error())
        .unwrap();
    assert_eq!(resp.get_pairs().len(), 150);
    for (i, pair) in (150..300).zip(resp.get_pairs()) {
        assert_eq!(pair.get_value(), i_to_val(i + 1));
    }

    for (kind, (before, after)) in kinds.iter().zip(before.iter().zip(counts())) {
        assert!(after > *before, "{} {} {}", kind, before, after);
    }
    cluster.stop();
    for name in [
        "CSE_READ_TRIAL_PORT",
        "CSE_PATH_TRIAL",
        "CSE_RAFT_TRIAL_PEERS",
    ] {
        std::env::remove_var(name);
    }
}

fn misses() -> u64 {
    ENGINE_DEFERRED_READ_MISSES
        .with_label_values(&["not_in_memory"])
        .get()
}

/// Commands and point gets on the trial's workers give their thread back while
/// a local file is read, and still see the right data.
#[test]
fn test_trial_deferred_reads() {
    std::env::set_var("CSE_SCHED_TRIAL", "on");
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
    let before = misses();
    let flushed_ts = client.get_ts().into_inner();
    // Prewrites look for newer versions in the flushed file.
    client.put_kv(100..200, trial_key, |i| i_to_val(i + 1));
    let written = misses();
    assert!(written > before, "{}", before);
    let tikv = TikvClient::new(trial.shared());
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
    assert!(misses() >= written + 100);
    assert_eq!(client.verify_data_with_ref_store(), (100, 0));
    fail::remove("local_file_page_cache_miss");
    trial.cluster.stop();
}

/// What one run of the load of [`metered_load`] was charged with, by build.
struct Metered {
    /// Milliseconds of CPU by resource group tag.
    tags: HashMap<Vec<u8>, u64>,
    /// Milliseconds of CPU by region.
    regions: HashMap<u64, u64>,
    /// Seconds of CPU in the read pool by keyspace.
    keyspaces: HashMap<u32, f64>,
    /// Highest CPU usage that PD heard of, for reads and for commands.
    pd: HashMap<u64, (u64, u64)>,
    /// Seconds of CPU that reads and commands took, whoever paid for it.
    used: [f64; 2],
    ids: [u64; 3],
}

const METERED_KEYSPACES: [&[u8; 4]; 3] = [b"x\x00\x10\x01", b"x\x00\x10\x02", b"x\x00\x10\x03"];

fn metered_key(keyspace: usize, i: usize) -> Vec<u8> {
    [
        &METERED_KEYSPACES[keyspace][..],
        format!("key_{:03}", i).as_bytes(),
    ]
    .concat()
}

fn read_pool_cpu(keyspace: u32) -> f64 {
    prometheus::gather()
        .iter()
        .filter(|f| f.get_name() == "tikv_yatp_pool_keyspace_task_slice_cpu_duration_seconds")
        .flat_map(|family| family.get_metric())
        .filter(|metric| {
            metric.get_label().iter().any(|label| {
                label.get_name() == "keyspace_id" && label.get_value() == keyspace.to_string()
            })
        })
        .map(|metric| metric.get_histogram().get_sample_sum())
        .sum()
}

/// Reads two regions three to one and writes to a third, each under its own
/// resource group tag, and returns what the store reported about it.
fn metered_load(shared_workers: bool) -> Metered {
    const KEYS: usize = 200;
    const READS: [usize; 2] = [1500, 500];
    const WRITES: usize = 400;
    std::env::set_var("CSE_READ_TRIAL_THREADS", "3");
    if shared_workers {
        std::env::set_var("CSE_PATH_TRIAL", "on");
    }
    let mut trial = TrialCluster::without_log(|conf| {
        conf.resource_metering.precision = ReadableDuration::millis(100);
        conf.resource_metering.report_receiver_interval = ReadableDuration::millis(500);
        conf.readpool.unified.enable_yatp_keyspace_metrics = true;
        conf.raft_store.pd_heartbeat_tick_interval = ReadableDuration::secs(1);
        // The store collects no CPU statistics with the shorter test interval.
        conf.raft_store.pd_store_heartbeat_tick_interval = ReadableDuration::secs(10);
    });
    std::env::remove_var("CSE_PATH_TRIAL");
    std::env::remove_var("CSE_READ_TRIAL_THREADS");

    let mut client = trial.cluster.new_client();
    let keyspaces = METERED_KEYSPACES.map(|k| ApiV2::get_u32_keyspace_id_by_key(k).unwrap());
    client.split_keyspaces(keyspaces);
    for keyspace in 0..3 {
        client.put_kv(0..KEYS, |i| metered_key(keyspace, i), i_to_val);
    }
    let ids = [0, 1, 2].map(|keyspace| client.get_region_id(&metered_key(keyspace, 0)));
    let pd = trial.cluster.get_pd_client();
    let addr = if shared_workers {
        trial.addr()
    } else {
        let config = trial.cluster.get_node_config(trial.node_id);
        config.server.addr.clone()
    };

    let metering = ResourceMeteringPubSubClient::new(trial.native());
    let mut records = metering.subscribe(&Default::default()).unwrap();
    let reported = Arc::new(Mutex::new((HashMap::new(), HashMap::new())));
    let sink = reported.clone();
    let reporter = std::thread::spawn(move || {
        while let Some(Ok(record)) = block_on(records.next()) {
            let mut reported = sink.lock().unwrap();
            let cpu = |items: &[GroupTagRecordItem]| {
                items
                    .iter()
                    .map(|i| i.get_cpu_time_ms() as u64)
                    .sum::<u64>()
            };
            if record.has_record() {
                let record = record.get_record();
                *reported
                    .0
                    .entry(record.get_resource_group_tag().to_vec())
                    .or_default() += cpu(record.get_items());
            } else {
                let record = record.get_region_record();
                *reported.1.entry(record.get_region_id()).or_default() += cpu(record.get_items());
            }
        }
    });

    let read_before = keyspaces.map(read_pool_cpu);
    let mut shared = SharedCpu::default();
    let used_before = [Work::Read, Work::Command].map(|work| own_cpu(work));
    let version = client.get_ts().into_inner();
    let mut threads = vec![];
    for (keyspace, reads) in READS.iter().copied().enumerate() {
        let mut ctx = client
            .new_rpc_ctx(ids[keyspace], &metered_key(keyspace, 0))
            .unwrap();
        ctx.set_keyspace_id(keyspaces[keyspace]);
        ctx.set_resource_group_tag(format!("read-{}", keyspace).into_bytes());
        let mut req = BatchGetRequest::default();
        req.set_context(ctx);
        req.set_keys(
            (0..KEYS)
                .map(|i| metered_key(keyspace, i))
                .collect::<Vec<_>>()
                .into(),
        );
        req.set_version(version);
        let tikv = TikvClient::new(connect(&addr));
        threads.push(std::thread::spawn(move || {
            for _ in 0..reads {
                let resp = tikv.kv_batch_get(&req).unwrap();
                assert!(!resp.has_region_error(), "{:?}", resp);
                assert_eq!(resp.get_pairs().len(), KEYS);
            }
        }));
    }
    let mut ctx = client.new_rpc_ctx(ids[2], &metered_key(2, 0)).unwrap();
    ctx.set_keyspace_id(keyspaces[2]);
    ctx.set_resource_group_tag(b"write".to_vec());
    let tikv = TikvClient::new(connect(&addr));
    let clock = pd.clone();
    threads.push(std::thread::spawn(move || {
        let ts = || block_on(clock.get_tso()).unwrap().into_inner();
        for _ in 0..WRITES {
            let keys: Vec<_> = (0..KEYS).map(|i| metered_key(2, i)).collect();
            let mut prewrite = PrewriteRequest::default();
            prewrite.set_context(ctx.clone());
            prewrite.set_start_version(ts());
            prewrite.set_lock_ttl(20_000);
            prewrite.set_primary_lock(keys[0].clone());
            let mutations: Vec<_> = keys
                .iter()
                .map(|key| {
                    let mut mutation = Mutation::default();
                    mutation.set_op(Op::Put);
                    mutation.set_key(key.clone());
                    mutation.set_value(vec![7; 100]);
                    mutation
                })
                .collect();
            prewrite.set_mutations(mutations.into());
            let resp = tikv.kv_prewrite(&prewrite).unwrap();
            assert!(
                !resp.has_region_error() && resp.get_errors().is_empty(),
                "{:?}",
                resp
            );
            let mut commit = CommitRequest::default();
            commit.set_context(ctx.clone());
            commit.set_start_version(prewrite.get_start_version());
            commit.set_keys(keys.into());
            commit.set_commit_version(ts());
            let resp = tikv.kv_commit(&commit).unwrap();
            assert!(!resp.has_region_error() && !resp.has_error(), "{:?}", resp);
        }
    }));
    let mut usage: HashMap<u64, (u64, u64)> = HashMap::new();
    let mut look = |shared: &mut SharedCpu| {
        shared.update();
        for id in ids {
            if let Some(stats) = pd.get_region_cpu_stats(id) {
                let highest = usage.entry(id).or_default();
                highest.0 = highest.0.max(stats.get_unified_read());
                highest.1 = highest.1.max(stats.get_scheduler());
            }
        }
        std::thread::sleep(Duration::from_millis(100));
    };
    while threads.iter().any(|thread| !thread.is_finished()) {
        look(&mut shared);
    }
    for thread in threads {
        thread.join().unwrap();
    }
    shared.update();
    let used = [
        (Work::Read, used_before[0]),
        (Work::Command, used_before[1]),
    ]
    .map(|(work, before)| match shared_workers {
        false => own_cpu(work) - before,
        true => shared.seconds(work),
    });
    // The last reports.
    for _ in 0..25 {
        look(&mut shared);
    }
    let read_after = keyspaces.map(read_pool_cpu);
    trial.cluster.stop();
    drop(metering);
    reporter.join().unwrap();
    let (tags, regions) = std::mem::take(&mut *reported.lock().unwrap());
    Metered {
        tags,
        regions,
        keyspaces: (0..3)
            .map(|i| (keyspaces[i], read_after[i] - read_before[i]))
            .collect(),
        pd: usage,
        used,
        ids,
    }
}

/// CPU seconds of the threads that do only this work.
fn own_cpu(work: Work) -> f64 {
    let name = match work {
        Work::Command => "sched-",
        _ => work.own_threads(),
    };
    let threads = THREAD_NAME_HASHMAP.lock().unwrap().clone();
    threads
        .iter()
        .filter(|(_, thread)| thread.starts_with(name))
        .filter_map(|(id, _)| Some(thread_stat(process_id(), *id).ok()?.total_cpu_time()))
        .sum()
}

/// Shared workers charge a statement, a region and a keyspace with the CPU that
/// they are charged with when every pool has its own threads.
#[test]
#[ignore = "CPU load; run manually with --ignored --nocapture"]
fn test_trial_cpu_accounting() {
    let runs =
        [("own", false), ("shared", true)].map(|(pool, shared)| (pool, metered_load(shared)));
    println!(
        "{:<10} {:<9} {:>9} {:>9} {:>9} {:>8} {:>8}",
        "pool", "load", "tag ms", "region ms", "keysp ms", "pd read", "pd sched"
    );
    let row = |run: &Metered, i: usize| {
        let tag: &[u8] = [&b"read-0"[..], b"read-1", b"write"][i];
        let keyspace = ApiV2::get_u32_keyspace_id_by_key(METERED_KEYSPACES[i]).unwrap();
        let get = |map: &HashMap<u64, u64>| map.get(&run.ids[i]).copied().unwrap_or_default();
        let (pd_read, pd_sched) = run.pd.get(&run.ids[i]).copied().unwrap_or_default();
        [
            run.tags.get(tag).copied().unwrap_or_default() as f64,
            get(&run.regions) as f64,
            run.keyspaces[&keyspace] * 1000.0,
            pd_read as f64,
            pd_sched as f64,
        ]
    };
    for (pool, run) in &runs {
        for i in 0..3 {
            let [tag, region, keyspace, pd_read, pd_sched] = row(run, i);
            println!(
                "{:<10} {:<9} {:>9} {:>9} {:>9.0} {:>8} {:>8}",
                pool,
                ["read-0", "read-1", "write"][i],
                tag,
                region,
                keyspace,
                pd_read,
                pd_sched
            );
        }
        println!(
            "{:<10} used by reads and commands {:.0?}",
            pool,
            run.used.map(|used| used * 1000.0)
        );
    }
    for (pool, run) in &runs {
        let rows = [0, 1, 2].map(|i| row(run, i));
        let [reads, commands] = run.used.map(|used| used * 1000.0);
        // All that reads and commands used is charged to them, by region and by
        // tag, and three quarters of the reads are the first tag's.
        let near = |value: f64, expected: f64| (0.85..1.15).contains(&(value / expected));
        for what in [0, 1] {
            let read = rows[0][what] + rows[1][what];
            assert!(near(read, reads), "{:?} {:?}", pool, rows);
            assert!(near(rows[0][what], read * 0.75), "{:?} {:?}", pool, rows);
            assert!(near(rows[2][what], commands), "{:?} {:?}", pool, rows);
        }
        let share = rows[0][2] / (rows[0][2] + rows[1][2]);
        assert!(near(share, 0.75), "{:?} {:?}", pool, rows);
        // PD hears of reads as reads and of commands as commands.
        assert!(rows[0][3] > rows[1][3] && rows[1][3] > 0.0 && rows[2][3] == 0.0);
        assert!(rows[2][4] > 0.0 && rows[0][4] + rows[1][4] == 0.0);
    }
}
