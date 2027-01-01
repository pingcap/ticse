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

use std::{sync::Arc, time::Duration};

use api_version::ApiV2;
use grpcio::{Channel, ChannelBuilder, EnvBuilder, RpcStatusCode};
use grpcio_health::{HealthClient, ServingStatus, proto::HealthCheckRequest};
use kvproto::tikvpb::TikvClient;
use security::SecurityManager;
use test_cloud_server::{ServerCluster, try_wait};
use tikv::{config::TikvConfig, server::config::GrpcCompressionType};
use tikv_util::codec::bytes::encode_bytes;

use crate::{alloc_node_id_vec, i_to_val};

/// Uses the test certificate, whose name is "tikv-server".
pub(crate) fn use_tls(conf: &mut TikvConfig, allowed_cn: &str) {
    let tls = test_util::new_security_cfg(None);
    conf.security.ca_path = tls.ca_path;
    conf.security.cert_path = tls.cert_path;
    conf.security.key_path = tls.key_path;
    conf.security.cert_allowed_cn = std::iter::once(allowed_cn.to_owned()).collect();
}

pub(crate) fn connect_tls(addr: &str) -> Channel {
    let security = SecurityManager::new(&test_util::new_security_cfg(None)).unwrap();
    let env = Arc::new(EnvBuilder::new().cq_count(1).build());
    security.connect(ChannelBuilder::new(env), addr)
}

fn key(i: usize) -> Vec<u8> {
    format!("x123key_{:03}", i).into_bytes()
}

/// How many requests of this type the store's grpcio server answered for the
/// shared workers.
fn answered_by_grpcio(kind: &str) -> u64 {
    prometheus::gather()
        .iter()
        .filter(|family| family.get_name() == "tikv_shared_worker_forward_total")
        .flat_map(|family| family.get_metric())
        .filter(|metric| {
            let has = |value| metric.get_label().iter().any(|l| l.get_value() == value);
            has("home") && has(kind)
        })
        .map(|metric| metric.get_counter().get_value() as u64)
        .sum()
}

/// Shared workers serve everything that clients and other stores send to the
/// store's address, also after a restart.
#[test]
fn test_shared_workers() {
    test_util::init_log_for_test();
    for (tls, compression) in [
        (false, GrpcCompressionType::None),
        (true, GrpcCompressionType::Gzip),
    ] {
        let nodes = alloc_node_id_vec(3);
        let start = |_, conf: &mut TikvConfig| {
            conf.server.shared_worker_count = 2;
            conf.server.grpc_compression_type = compression;
            conf.server.raft_client_grpc_compression_type = compression;
            if tls {
                use_tls(conf, "tikv-server");
            }
        };
        let mut cluster = ServerCluster::new(nodes.clone(), start);
        cluster.wait_region_replicated(&[], 3);
        let mut client = cluster.new_client();
        client.split_keyspace(ApiV2::get_u32_keyspace_id_by_key(b"x123").unwrap_or_default());
        client.put_kv(100..200, key, i_to_val);
        cluster.restart_node(nodes[0], Duration::from_secs(1), false, start);
        client.put_kv(150..300, key, |i| i_to_val(i + 1));
        assert_eq!(client.verify_data_with_ref_store(), (200, 0));
        for id in &nodes {
            let last = encode_bytes(&key(299));
            let replicated = || {
                let snap = cluster.get_snap(*id, &last);
                snap.has_data_in_prefix(&key(299)).unwrap()
            };
            assert!(try_wait(replicated, 20), "node {}", id);
        }

        for id in &nodes {
            let addr = &cluster.get_node_config(*id).server.addr;
            let channel = if tls {
                connect_tls(addr)
            } else {
                ChannelBuilder::new(Arc::new(EnvBuilder::new().cq_count(1).build())).connect(addr)
            };
            let resp = HealthClient::new(channel.clone())
                .check(&HealthCheckRequest::default())
                .unwrap();
            assert_eq!(resp.get_status(), ServingStatus::Serving);
            // Only the grpcio server has these methods.
            let tikv = TikvClient::new(channel);
            let before = answered_by_grpcio("tikv_other");
            let resp = tikv.get_health_feedback(&Default::default()).unwrap();
            assert_ne!(resp.get_health_feedback().get_store_id(), 0);
            match tikv.raw_get(&Default::default()).unwrap_err() {
                grpcio::Error::RpcFailure(status) => {
                    assert_eq!(status.code(), RpcStatusCode::UNIMPLEMENTED)
                }
                err => panic!("unexpected error {:?}", err),
            }
            assert!(answered_by_grpcio("tikv_other") >= before + 2);
        }
        cluster.stop();
    }
}
