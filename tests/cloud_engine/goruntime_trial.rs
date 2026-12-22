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

use std::{net::TcpListener, sync::Arc};

use grpcio::{Channel, ChannelBuilder, EnvBuilder, RpcStatusCode};
use grpcio_health::{HealthClient, ServingStatus, proto::HealthCheckRequest};
use test_cloud_server::ServerCluster;
use tikv::config::TikvConfig;

use crate::alloc_node_id;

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
    loop {
        let first = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = first.local_addr().unwrap().port();
        if port < 65535 && TcpListener::bind(("127.0.0.1", port + 1)).is_ok() {
            return port;
        }
    }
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
