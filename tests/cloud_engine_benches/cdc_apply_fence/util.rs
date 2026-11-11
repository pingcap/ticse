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

use std::{
    sync::{
        Arc, Barrier,
        atomic::{AtomicU64, Ordering},
    },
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
use test_cloud_server::{
    ServerCluster,
    client::{ClusterClient, TxnMutations},
    util::Mutation,
};
use tikv_util::config::ReadableSize;
use txn_types::TimeStamp;

// Payload content does not affect the measured apply path; only the encoded
// mutation size does. The light tier preserves the previous 15-byte value
// size of `b"cdc-apply-fence"`.
const VALUE_FILL_BYTE: u8 = b'v';

#[derive(Clone, Copy)]
pub enum Case {
    CdcDisabledTransaction,
    CdcEnabledTransaction,
}

impl Case {
    pub const ALL: [Self; 2] = [Self::CdcDisabledTransaction, Self::CdcEnabledTransaction];

    pub fn name(self) -> &'static str {
        match self {
            Self::CdcDisabledTransaction => "cdc_disabled_transaction",
            Self::CdcEnabledTransaction => "cdc_enabled_transaction",
        }
    }

    fn cdc_enabled(self) -> bool {
        matches!(self, Self::CdcEnabledTransaction)
    }
}

/// One measurement tier, defined by the value size of the single mutation in
/// each transaction and the number of concurrent client workers.
#[derive(Clone, Copy)]
pub enum Workload {
    Light,
    Medium,
    Heavy,
}

impl Workload {
    pub const ALL: [Self; 3] = [Self::Light, Self::Medium, Self::Heavy];

    pub fn name(self) -> &'static str {
        match self {
            Self::Light => "light",
            Self::Medium => "medium",
            Self::Heavy => "heavy",
        }
    }

    fn value_size(self) -> usize {
        match self {
            Self::Light => 15,
            Self::Medium => 1024,
            Self::Heavy => 4096,
        }
    }

    fn concurrency(self) -> usize {
        match self {
            Self::Light => 1,
            Self::Medium => 32,
            Self::Heavy => 64,
        }
    }

    fn value(self) -> Vec<u8> {
        vec![VALUE_FILL_BYTE; self.value_size()]
    }
}

// All latency vectors hold client-observed response latencies of synchronous
// transaction RPCs, not direct internal callback durations.
pub struct SectionMeasurement {
    pub elapsed: Duration,
    pub prewrite_latencies: Vec<Duration>,
    pub commit_latencies: Vec<Duration>,
    pub operations: u64,
}

pub struct BenchmarkFixture {
    subscription: Option<CdcSubscription>,
    cluster: ServerCluster,
    client: ClusterClient,
    next_key: Arc<AtomicU64>,
    region_id: u64,
}

struct CdcSubscription {
    _request_tx: ClientDuplexSender<ChangeDataRequest>,
}

struct PendingCommit {
    mutations: TxnMutations,
    start_ts: TimeStamp,
    commit_ts: TimeStamp,
}

struct WorkerMeasurement {
    prewrite_latencies: Vec<Duration>,
    commit_latencies: Vec<Duration>,
    operations: u64,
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
            next_key: Arc::new(AtomicU64::new(0)),
            region_id: 0,
        };

        // The first setup writes must not race the region's initial leader
        // election, which can still be in progress right after cluster start.
        let region_id = fixture.client.get_region_id(b"x123");
        fixture.wait_region_leader(region_id);

        // Setup always uses the light payload so every tier preloads the same
        // region state and stays far below the region split threshold.
        for _ in 0..data_count {
            fixture.write_prewrite_and_commit();
        }
        fixture.region_id = region_id;
        if case.cdc_enabled() {
            fixture.subscription = Some(fixture.start_cdc_subscription(node_id));
        }
        fixture
    }

    /// Runs one measured section of `operations` complete transactions
    /// (prewrite + commit) spread over the workload's concurrent workers.
    /// Thread spawn and client construction happen before the timed window;
    /// the window opens when all workers release at the start barrier.
    pub fn run_section(&mut self, workload: Workload, operations: u64) -> SectionMeasurement {
        let concurrency = workload.concurrency() as u64;
        let base = operations / concurrency;
        let remainder = operations % concurrency;
        let start = Arc::new(Barrier::new(workload.concurrency() + 1));
        let mut handles = Vec::with_capacity(workload.concurrency());
        for index in 0..concurrency {
            let worker_operations = base + u64::from(index < remainder);
            let client = self.cluster.new_client();
            let key_counter = Arc::clone(&self.next_key);
            let value = workload.value();
            let start = Arc::clone(&start);
            handles.push(thread::spawn(move || {
                run_worker(client, key_counter, value, start, worker_operations)
            }));
        }
        start.wait();
        let started = Instant::now();
        let mut measurement = SectionMeasurement {
            elapsed: Duration::ZERO,
            prewrite_latencies: Vec::with_capacity(operations as usize),
            commit_latencies: Vec::with_capacity(operations as usize),
            operations: 0,
        };
        for handle in handles {
            let worker = handle.join().expect("benchmark worker panicked");
            measurement
                .prewrite_latencies
                .extend(worker.prewrite_latencies);
            measurement.commit_latencies.extend(worker.commit_latencies);
            measurement.operations += worker.operations;
        }
        measurement.elapsed = started.elapsed();
        measurement
    }

    fn wait_region_leader(&self, region_id: u64) {
        let deadline = Instant::now() + Duration::from_secs(30);
        while self.cluster.leader_of_region(region_id).is_none() {
            assert!(
                Instant::now() < deadline,
                "region leader was not elected in time"
            );
            thread::sleep(Duration::from_millis(50));
        }
    }

    fn write_prewrite_and_commit(&mut self) {
        let (commit, _) =
            measured_prewrite(&mut self.client, &self.next_key, &Workload::Light.value());
        measured_commit(&mut self.client, commit);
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

fn run_worker(
    mut client: ClusterClient,
    key_counter: Arc<AtomicU64>,
    value: Vec<u8>,
    start: Arc<Barrier>,
    operations: u64,
) -> WorkerMeasurement {
    start.wait();
    let mut prewrite_latencies = Vec::with_capacity(operations as usize);
    let mut commit_latencies = Vec::with_capacity(operations as usize);
    for _ in 0..operations {
        let (pending, prewrite_latency) = measured_prewrite(&mut client, &key_counter, &value);
        prewrite_latencies.push(prewrite_latency);
        commit_latencies.push(measured_commit(&mut client, pending));
    }
    WorkerMeasurement {
        prewrite_latencies,
        commit_latencies,
        operations,
    }
}

fn measured_prewrite(
    client: &mut ClusterClient,
    key_counter: &AtomicU64,
    value: &[u8],
) -> (PendingCommit, Duration) {
    let key = next_key(key_counter);
    let start_ts = client.get_ts();
    let mutations = TxnMutations::from_normal(vec![mutation(key, value)]);
    let started = Instant::now();
    let response = client
        .kv_prewrite_single_region_without_retry(
            mutations.primary(),
            None,
            mutations.clone(),
            start_ts,
        )
        .expect("prewrite RPC failed");
    assert!(!response.has_region_error(), "{:?}", response);
    assert!(response.get_errors().is_empty(), "{:?}", response);
    let prewrite_latency = started.elapsed();

    (
        PendingCommit {
            mutations,
            start_ts,
            commit_ts: client.get_ts(),
        },
        prewrite_latency,
    )
}

fn measured_commit(client: &mut ClusterClient, commit: PendingCommit) -> Duration {
    let started = Instant::now();
    black_box(
        client
            .kv_commit(commit.mutations, commit.start_ts, commit.commit_ts, false)
            .expect("commit RPC failed"),
    );
    started.elapsed()
}

fn next_key(key_counter: &AtomicU64) -> Vec<u8> {
    let seq = key_counter.fetch_add(1, Ordering::Relaxed);
    format!("x123cdc-apply-fence-{seq:020}").into_bytes()
}

fn mutation(key: Vec<u8>, value: &[u8]) -> Mutation {
    let mut mutation = Mutation::default();
    mutation.set_op(Op::Put);
    mutation.set_key(key);
    mutation.set_value(value.to_vec());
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
