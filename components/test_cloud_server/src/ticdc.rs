// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use serde_derive::Serialize;

// Ref: https://docs.pingcap.com/tidb/stable/ticdc-open-api-v2/#parameter-descriptions.
#[rustfmt::skip]
/*
{
  "changefeed_id":"rep-task",
  "sink_uri":"mysql://root@127.0.0.1:4455",
  "start_ts": 460426866192809988,
  "replica_config":{
    "enable_sync_point":true,
    "sync_point_interval":"30s",
    "filter":{
      "rules":["sbtest.*"]
    }
  }
}
 */
#[derive(Serialize, Default)]
pub struct ChangefeedParams {
    pub changefeed_id: String,
    pub sink_uri: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub start_ts: Option<u64>,
    pub replica_config: ChangefeedReplicaConfig,
}

#[derive(Serialize, Default)]
pub struct ChangefeedReplicaConfig {
    pub enable_sync_point: bool,
    pub sync_point_interval: String, // Minimum is 30s.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub filter: Option<ChangefeedFilter>,
}

#[derive(Serialize, Default)]
pub struct ChangefeedFilter {
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub rules: Vec<String>,
}

use std::{
    collections::HashMap,
    net::TcpListener,
    sync::{Arc, Mutex},
    thread,
};

use async_trait::async_trait;
use grpcio::{ChannelBuilder, EnvBuilder, Environment};
use hyper::{http::StatusCode, service::service_fn, Body, Method, Request, Response};
use pd_client::PdClient;
use replication_worker::{KeyspaceService, KeyspaceStates};
use security::SecurityConfig;
use test_pd_client::{PdClientExt, PdWrapper, TestPdClient};
use tikv_client::codec::ApiV1TxnCodec;

use crate::client::{ClusterClient, ClusterClientOptions, RefStore};

pub struct TestCdcClient {
    addr: String,
    shutdown_tx: Option<tokio::sync::oneshot::Sender<()>>,
    handle: Option<thread::JoinHandle<()>>,
}

impl TestCdcClient {
    pub fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();

        let handle = thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                let make_svc = hyper::service::make_service_fn(|_| async {
                    Ok::<_, hyper::Error>(service_fn(|req: Request<Body>| async move {
                        let (parts, _body) = req.into_parts();
                        match (parts.method, parts.uri.path()) {
                            (Method::GET, "/api/v2/status") => Ok::<_, hyper::Error>(
                                Response::new(Body::from(r#"{"liveness":0}"#)),
                            ),
                            _ => Ok::<_, hyper::Error>(
                                Response::builder()
                                    .status(StatusCode::NOT_FOUND)
                                    .body(Body::from("Not Found"))
                                    .unwrap(),
                            ),
                        }
                    }))
                });

                let server = hyper::Server::from_tcp(listener).unwrap().serve(make_svc);

                tokio::select! {
                    _ = server => {}
                    _ = shutdown_rx => {}
                }
            })
        });

        Self {
            addr,
            shutdown_tx: Some(shutdown_tx),
            handle: Some(handle),
        }
    }

    pub fn addr(&self) -> &str {
        &self.addr
    }
}

impl Drop for TestCdcClient {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

pub struct KeyspaceTestService {
    keyspace_id: u32,
    merged_store_id: u64,
    advertise_addr: String,
    pd_url: String,
    cdc_addr: String,

    _pd: PdWrapper,
    _cdc: TestCdcClient,

    states: KeyspaceStates,
    pd_client: Arc<TestPdClient>,
}

impl KeyspaceTestService {
    pub fn new(keyspace_id: u32, merged_store_id: u64, advertise_addr: String) -> Self {
        let pd = PdWrapper::new_test(1, &SecurityConfig::default(), None);
        let pd_client = pd.test_client().unwrap();
        let cdc = TestCdcClient::start();
        let pd_url = pd
            .endpoints()
            .and_then(|e| e.first())
            .expect("test PD must have endpoints")
            .clone();

        let cdc_addr = cdc.addr().to_string();
        let states = KeyspaceStates::new_provisioned(pd_url.clone(), cdc_addr.clone());

        Self {
            keyspace_id,
            merged_store_id,
            advertise_addr,
            pd_url,
            cdc_addr,
            _pd: pd,
            _cdc: cdc,
            states,
            pd_client,
        }
    }

    pub fn pd_url(&self) -> &str {
        &self.pd_url
    }

    pub fn cdc_addr(&self) -> &str {
        &self.cdc_addr
    }

    pub fn pd_client_ext(&self) -> Arc<dyn PdClientExt> {
        self.pd_client.clone()
    }

    pub fn new_cluster_client(&self) -> ClusterClient {
        let env: Arc<Environment> = Arc::new(EnvBuilder::new().cq_count(1).build());
        let mut channels = HashMap::default();
        let stores = self.pd_client.get_all_stores(true).expect("get_all_stores");
        for store in stores {
            let channel = ChannelBuilder::new(env.clone())
                .keepalive_time(std::time::Duration::from_secs(1))
                .keepalive_timeout(std::time::Duration::from_secs(1))
                .connect(store.get_address());
            channels.insert(store.get_id(), channel);
        }

        ClusterClient {
            opts: ClusterClientOptions::default(),
            pd_client: self.pd_client.clone(),
            channels,
            region_ranges: Default::default(),
            regions: Default::default(),
            ref_store: Arc::new(Mutex::new(RefStore::default())),
            max_ts: Default::default(),
            async_commit: false,
            lock_resolver: None,
            txn_file_helper: None,
        }
    }

    pub async fn new_txn_client(&self) -> tikv_client::TransactionClient<ApiV1TxnCodec> {
        tikv_client::TransactionClient::new_with_codec(
            vec![self.pd_url.clone()],
            tikv_client::Config::default(),
            ApiV1TxnCodec::default(),
        )
        .await
        .unwrap()
    }
}

#[async_trait]
impl KeyspaceService for KeyspaceTestService {
    fn keyspace_id(&self) -> u32 {
        self.keyspace_id
    }

    async fn start(&mut self) -> replication_worker::Result<()> {
        if !self.pd_client.is_cluster_bootstrapped()? {
            let mut store = kvproto::metapb::Store::new();
            store.set_id(self.merged_store_id);
            store.set_address(self.advertise_addr.clone());
            store.set_node_state(kvproto::metapb::NodeState::Serving);

            let mut initial_region = kvproto::metapb::Region::new();
            initial_region.set_id(1);
            let mut initial_peer = kvproto::metapb::Peer::new();
            initial_peer.set_id(1);
            initial_peer.set_store_id(self.merged_store_id);
            initial_region.set_peers(vec![initial_peer].into());
            let mut initial_epoch = kvproto::metapb::RegionEpoch::new();
            initial_epoch.set_version(1);
            initial_epoch.set_conf_ver(1);
            initial_region.set_region_epoch(initial_epoch);

            self.pd_client.bootstrap_cluster(store, initial_region)?;
        }
        Ok(())
    }

    async fn destroy(&mut self) -> replication_worker::Result<()> {
        Ok(())
    }

    fn get_states(&self) -> &KeyspaceStates {
        &self.states
    }

    fn get_states_mut(&mut self) -> &mut KeyspaceStates {
        &mut self.states
    }

    fn get_pd_client(&self) -> Arc<dyn PdClient> {
        self.pd_client.clone()
    }
}
