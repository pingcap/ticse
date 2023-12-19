// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;

use grpcio::EnvBuilder;
use kvproto::{metapb, pdpb};
use pd_client;
use security::{SecurityConfig, SecurityManager};

use crate::{TestPdClient, TestPdClientTrait};

impl TestPdClientTrait for pd_client::RpcClient {
    fn get_regions_number(&self) -> usize {
        unimplemented!()
    }

    fn get_all_regions(&self) -> Vec<metapb::Region> {
        unimplemented!()
    }

    fn transfer_leader(&self, _region_id: u64, _peer: metapb::Peer, _peers: Vec<metapb::Peer>) {
        unimplemented!()
    }

    fn region_leader_must_be(&self, _region_id: u64, _peer: metapb::Peer) {
        unimplemented!()
    }

    fn must_remove_peer(&self, _region_id: u64, _peer: metapb::Peer) {
        unimplemented!()
    }

    fn must_split_region(
        &self,
        _region: metapb::Region,
        _policy: pdpb::CheckPolicy,
        _keys: Vec<Vec<u8>>,
    ) {
        unimplemented!()
    }

    fn split_region(
        &self,
        _region: metapb::Region,
        _policy: pdpb::CheckPolicy,
        _keys: Vec<Vec<u8>>,
    ) {
        unimplemented!()
    }

    fn merge_region(&self, _from: u64, _target: u64) {
        unimplemented!()
    }

    fn try_merge_region(&self, _from: u64, _target: u64) {
        unimplemented!()
    }
}

pub struct TestPdServerClient {
    client: Arc<TestPdClient>,
    server: Option<test_pd::Server<crate::Service>>,
    endpoints: Option<Vec<String>>,
}

pub struct RealPdClient {
    client: Arc<pd_client::RpcClient>,
    endpoints: Vec<String>,
}

/// A wrapper to provide an uniform interface for both real and test PD client.
pub enum PdClientWrapper {
    Test(TestPdServerClient),
    Real(RealPdClient),
}

impl PdClientWrapper {
    /// No PD server when `pd_server_count` is zero.
    pub fn new_test_client(pd_server_count: usize) -> Self {
        let client = Arc::new(TestPdClient::new(1, false));
        let server = (pd_server_count > 0).then(|| {
            let pd_service = crate::Service::new(client.clone());
            test_pd::Server::with_case(pd_server_count, Arc::new(pd_service))
        });
        let endpoints = server.map(|s| {
            s.bind_addrs()
                .into_iter()
                .map(|(host, port)| format!("{}:{}", host, port))
                .collect::<Vec<_>>()
        });
        Self::Test(TestPdServerClient {
            client,
            server,
            endpoints,
        })
    }

    pub fn new_real_client(endpoints: Vec<String>) -> Self {
        let env = Arc::new(EnvBuilder::new().cq_count(1).build());
        let mgr = Arc::new(SecurityManager::new(&SecurityConfig::default()).unwrap());
        let cfg = pd_client::Config::new(endpoints.clone());
        cfg.validate().unwrap();
        let client = pd_client::RpcClient::new(&cfg, Some(env), mgr)
            .unwrap_or_else(|e| panic!("failed to create rpc client: {:?}", e));
        Self::Real(RealPdClient {
            client: Arc::new(client),
            endpoints,
        })
    }

    pub fn get(&self) -> Arc<dyn TestPdClientTrait> {
        match self {
            PdClientWrapper::Test(c) => c.client.clone(),
            PdClientWrapper::Real(c) => c.clone(),
        }
    }

    pub fn endpoints(&self) -> Option<&[String]> {
        match self {
            PdClientWrapper::Test(c) => c.endpoints.as_ref().map(|eps| eps.as_slice()),
            PdClientWrapper::Real(c) => Some(&c.endpoints),
        }
    }
}
