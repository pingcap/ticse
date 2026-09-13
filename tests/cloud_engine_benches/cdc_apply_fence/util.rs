// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    sync::Arc,
    thread,
    time::{Duration, Instant},
};

use cdc::recv_timeout;
use criterion::black_box;
use futures::{SinkExt, executor::block_on};
use grpcio::{ChannelBuilder, ClientDuplexSender, EnvBuilder, WriteFlags};
use kvproto::{
    cdcpb::{ChangeDataClient, ChangeDataRequest, ChangeDataRequestRegister, EventLogType},
    kvrpcpb::Op,
};
use pd_client::PdClient;
use rfstore::store::metrics::APPLY_CDC_FENCE_FLUSH_TOTAL;
use test_cloud_server::{
    ServerCluster,
    client::{ClusterClient, TxnMutations},
    util::Mutation,
};
use tikv_util::config::ReadableSize;
use txn_types::TimeStamp;

const VALUE: &[u8] = b"cdc-apply-fence";

#[derive(Clone, Copy)]
pub enum Case {
    CdcDisabled,
    CdcEnabledNoQualifying,
    CdcEnabledPrewriteHeavy,
}

impl Case {
    pub fn name(self) -> &'static str {
        match self {
            Self::CdcDisabled => "cdc_disabled",
            Self::CdcEnabledNoQualifying => "cdc_enabled_no_qualifying",
            Self::CdcEnabledPrewriteHeavy => "cdc_enabled_prewrite_heavy",
        }
    }

    fn cdc_enabled(self) -> bool {
        match self {
            Self::CdcDisabled => false,
            Self::CdcEnabledNoQualifying | Self::CdcEnabledPrewriteHeavy => true,
        }
    }

    pub fn expected_fence_cuts(self, operation_count: u64) -> u64 {
        match self {
            Self::CdcDisabled | Self::CdcEnabledNoQualifying => 0,
            Self::CdcEnabledPrewriteHeavy => operation_count,
        }
    }
}

pub struct SectionMeasurement {
    pub elapsed: Duration,
    pub fence_cuts: u64,
    pub latencies: Vec<Duration>,
    pub operations: u64,
}

pub struct BenchmarkFixture {
    subscription: Option<CdcSubscription>,
    cluster: ServerCluster,
    client: ClusterClient,
    next_key: u64,
    region_id: u64,
}

struct CdcSubscription {
    _request_tx: ClientDuplexSender<ChangeDataRequest>,
}

struct PendingCommit {
    mutations: TxnMutations,
    start_ts: TimeStamp,
    commit_ts: TimeStamp,
    prewrite_latency: Duration,
}

impl BenchmarkFixture {
    pub fn new(node_id: u16, case: Case, data_count: usize) -> Self {
        let cluster = ServerCluster::new(vec![node_id], |_, conf| {
            conf.coprocessor.region_split_size = ReadableSize::gb(1);
            conf.cdc.enable = case.cdc_enabled();
        });
        let client = cluster.new_client();
        let mut fixture = Self {
            subscription: None,
            cluster,
            client,
            next_key: 0,
            region_id: 0,
        };

        for _ in 0..data_count {
            fixture.write_prewrite_and_commit();
        }
        fixture.region_id = fixture.client.get_region_id(b"x123");
        if case.cdc_enabled() {
            fixture.subscription = Some(fixture.start_cdc_subscription(node_id));
        }
        fixture
    }

    pub fn run_section(&mut self, case: Case, operations: u64) -> SectionMeasurement {
        match case {
            Case::CdcDisabled | Case::CdcEnabledPrewriteHeavy => {
                let fence_before = APPLY_CDC_FENCE_FLUSH_TOTAL.get();
                let started = Instant::now();
                let mut latencies = Vec::new();
                for _ in 0..operations {
                    latencies.push(self.write_prewrite_and_commit());
                }
                SectionMeasurement {
                    elapsed: started.elapsed(),
                    fence_cuts: APPLY_CDC_FENCE_FLUSH_TOTAL.get() - fence_before,
                    latencies,
                    operations,
                }
            }
            Case::CdcEnabledNoQualifying => {
                let commits = (0..operations)
                    .map(|_| self.prewrite_for_commit())
                    .collect::<Vec<_>>();
                let fence_before = APPLY_CDC_FENCE_FLUSH_TOTAL.get();
                let started = Instant::now();
                let mut latencies = Vec::new();
                for commit in commits {
                    latencies.push(self.commit(commit));
                }
                SectionMeasurement {
                    elapsed: started.elapsed(),
                    fence_cuts: APPLY_CDC_FENCE_FLUSH_TOTAL.get() - fence_before,
                    latencies,
                    operations,
                }
            }
        }
    }

    fn write_prewrite_and_commit(&mut self) -> Duration {
        let commit = self.prewrite();
        let latency = commit.prewrite_latency;
        self.commit(commit);
        latency
    }

    fn prewrite_for_commit(&mut self) -> PendingCommit {
        self.prewrite_inner(false)
    }

    fn prewrite(&mut self) -> PendingCommit {
        self.prewrite_inner(true)
    }

    fn prewrite_inner(&mut self, measure_latency: bool) -> PendingCommit {
        let key = self.next_key();
        let start_ts = self.client.get_ts();
        let mutations = TxnMutations::from_normal(vec![mutation(key)]);
        let started = measure_latency.then(Instant::now);
        let response = self
            .client
            .kv_prewrite_single_region_without_retry(
                mutations.primary(),
                None,
                mutations.clone(),
                start_ts,
            )
            .expect("prewrite RPC failed");
        assert!(!response.has_region_error(), "{:?}", response);
        assert!(response.get_errors().is_empty(), "{:?}", response);

        PendingCommit {
            mutations,
            start_ts,
            commit_ts: self.client.get_ts(),
            prewrite_latency: started.map_or(Duration::ZERO, |started| started.elapsed()),
        }
    }

    fn commit(&mut self, commit: PendingCommit) -> Duration {
        let started = Instant::now();
        black_box(
            self.client
                .kv_commit(commit.mutations, commit.start_ts, commit.commit_ts, false)
                .expect("commit RPC failed"),
        );
        started.elapsed()
    }

    fn next_key(&mut self) -> Vec<u8> {
        let key = format!("x123cdc-apply-fence-{:020}", self.next_key).into_bytes();
        self.next_key += 1;
        key
    }

    fn start_cdc_subscription(&mut self, node_id: u16) -> CdcSubscription {
        let region = self.client.get_region_by_id(self.region_id);
        let server_addr = self.cluster.get_node_config(node_id).server.addr.clone();
        let env = Arc::new(EnvBuilder::new().cq_count(1).build());
        let channel = ChannelBuilder::new(env).connect(&server_addr);
        let cdc = ChangeDataClient::new(channel);
        let (mut request_tx, mut response_rx) = cdc.event_feed().expect("create CDC event feed");

        let mut request = ChangeDataRequest::default();
        request.set_region_id(self.region_id);
        request.set_request_id(1);
        request.set_region_epoch(region.epoch);
        request.set_checkpoint_ts(0);
        request.mut_header().set_cluster_id(
            self.cluster
                .get_pd_client()
                .get_cluster_id()
                .expect("cluster ID"),
        );
        request.set_register(ChangeDataRequestRegister::new());
        block_on(request_tx.send((request, WriteFlags::default())))
            .expect("register CDC event feed");

        wait_for_initialized(&mut response_rx);
        thread::spawn(move || {
            loop {
                match recv_timeout(&mut response_rx, Duration::from_millis(100)) {
                    Ok(Some(Ok(_))) | Ok(None) => {}
                    Ok(Some(Err(_))) | Err(_) => return,
                }
            }
        });

        CdcSubscription {
            _request_tx: request_tx,
        }
    }
}

fn mutation(key: Vec<u8>) -> Mutation {
    let mut mutation = Mutation::default();
    mutation.set_op(Op::Put);
    mutation.set_key(key);
    mutation.set_value(VALUE.to_vec());
    mutation
}

fn wait_for_initialized(
    response_rx: &mut grpcio::ClientDuplexReceiver<kvproto::cdcpb::ChangeDataEvent>,
) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        assert!(
            Instant::now() < deadline,
            "CDC event feed was not initialized"
        );
        let Some(event) =
            recv_timeout(response_rx, Duration::from_secs(1)).expect("receive CDC event")
        else {
            continue;
        };
        let event = event.expect("CDC event feed failed");
        if event.get_events().iter().any(|event| {
            event
                .get_entries()
                .get_entries()
                .iter()
                .any(|row| row.get_type() == EventLogType::Initialized)
        }) {
            return;
        }
    }
}
