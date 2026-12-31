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

//! Request budgets: what a request costs a store whose shared workers do all of
//! its work, checked against the measured costs in [`SHAPES`]. A change that
//! makes the request path dearer fails here and not in a benchmark.

use std::{fmt::Write, sync::Arc};

use api_version::ApiV2;
use futures::{SinkExt, StreamExt, executor::block_on};
use grpcio::{ChannelBuilder, ClientDuplexReceiver, EnvBuilder, StreamingCallSink, WriteFlags};
use kvproto::{
    kvrpcpb::{CommitRequest, GetRequest, Mutation, PrewriteRequest},
    tikvpb::{
        BatchCommandsRequest, BatchCommandsRequestRequest, BatchCommandsResponse,
        BatchCommandsResponseResponse, TikvClient,
    },
};
use test_cloud_server::{ServerCluster, client::ClusterClient};
use tikv_util::{
    config::{AbsoluteOrPercentSize, ReadableSize},
    poll_watch::{Work, costs::of},
};

use crate::{alloc_node_id, i_to_val};

/// How often a shape runs before it is measured, and then in how many groups of
/// how many runs. The cost is that of the median group: the runs of a group
/// share the work that the Raft loop has of its own, and what happens once in a
/// while, such as a full memtable, does not count.
const WARM_UPS: usize = 50;
const GROUPS: usize = 11;
const RUNS: usize = 20;

/// Room over the measured cost, in percent.
const COUNT_ROOM: u64 = 5;
const BYTES_ROOM: u64 = 10;
/// And the allocations and bytes that something else may add to a request that
/// has none.
const COUNT_SPARE: u64 = 1;
const BYTES_SPARE: u64 = 512;

#[derive(Clone, Copy, Debug)]
enum Request {
    /// One key.
    Get,
    /// A prewrite and a commit of this many keys.
    Write(usize),
}

/// Allocations and their bytes: on the way of the request itself, and in the
/// Raft loop and apply. They are the same on either runtime, and for goroutines
/// as for tasks.
struct Budget {
    request: (u64, u64),
    replication: (u64, u64),
    /// How often a worker takes the request up, as tasks and as goroutines. A
    /// goroutine reads beside its connection: the connection starts it, it
    /// reads, and the connection sends.
    polls: [u64; 2],
    /// How often work comes back to a worker from another thread: once for each
    /// prewrite and commit, from the thread that writes the Raft log.
    hand_offs: u64,
}

/// The test prints the costs of today's tree: paste them when a change lowers
/// one. Raise one only with the reason in the commit message.
const SHAPES: &[(Request, Budget)] = &[
    (Request::Get, budget((41, 34_051), (0, 0), [1, 3], 0)),
    (
        Request::Write(1),
        budget((169, 95_779), (139, 23_845), [8, 8], 2),
    ),
    (
        Request::Write(10),
        budget((424, 116_482), (350, 41_658), [8, 8], 2),
    ),
    (
        Request::Write(100),
        budget((3_019, 327_197), (2_164, 192_358), [9, 9], 4),
    ),
];

const fn budget(
    request: (u64, u64),
    replication: (u64, u64),
    polls: [u64; 2],
    hand_offs: u64,
) -> Budget {
    Budget {
        request,
        replication,
        polls,
        hand_offs,
    }
}

fn key(i: usize) -> Vec<u8> {
    format!("x123key_{:05}", i).into_bytes()
}

/// Sends one request at a time, as TiDB does.
struct Client {
    cluster: ClusterClient,
    region_id: u64,
    /// Its stream ends with it.
    _tikv: TikvClient,
    sender: StreamingCallSink<BatchCommandsRequest>,
    receiver: ClientDuplexReceiver<BatchCommandsResponse>,
    next_id: u64,
}

impl Client {
    fn new(cluster: &ServerCluster, node_id: u16) -> Self {
        let mut client = cluster.new_client();
        client.split_keyspace(ApiV2::get_u32_keyspace_id_by_key(b"x123").unwrap_or_default());
        client.put_kv(0..100, key, i_to_val);
        let region_id = client.get_region_id(&key(0));
        let env = Arc::new(EnvBuilder::new().cq_count(1).build());
        let addr = &cluster.get_node_config(node_id).server.addr;
        let tikv = TikvClient::new(ChannelBuilder::new(env).connect(addr));
        let (sender, receiver) = tikv.batch_commands().unwrap();
        Self {
            cluster: client,
            region_id,
            _tikv: tikv,
            sender,
            receiver,
            next_id: 0,
        }
    }

    fn call(&mut self, req: BatchCommandsRequestRequest) -> BatchCommandsResponseResponse {
        self.next_id += 1;
        let mut batch = BatchCommandsRequest::default();
        batch.set_request_ids(vec![self.next_id]);
        batch.set_requests(vec![req].into());
        block_on(self.sender.send((batch, WriteFlags::default()))).unwrap();
        let mut resp = block_on(self.receiver.next()).unwrap().unwrap();
        assert_eq!(resp.get_request_ids(), [self.next_id]);
        resp.take_responses().remove(0)
    }

    fn run(&mut self, request: Request) {
        let ctx = self.cluster.new_rpc_ctx(self.region_id, &key(0)).unwrap();
        let start_ts = self.cluster.get_ts().into_inner();
        match request {
            Request::Get => {
                let mut get = GetRequest::default();
                get.set_context(ctx);
                get.set_key(key(1));
                get.set_version(start_ts);
                let mut req = BatchCommandsRequestRequest::default();
                req.set_get(get);
                let resp = self.call(req);
                let resp = resp.get_get();
                assert!(!resp.has_region_error() && !resp.has_error(), "{:?}", resp);
                assert_eq!(resp.get_value(), i_to_val(1));
            }
            Request::Write(keys) => {
                let mutations: Vec<_> = (0..keys)
                    .map(|i| {
                        let mut mutation = Mutation::default();
                        mutation.set_key(key(i));
                        mutation.set_value(i_to_val(i));
                        mutation
                    })
                    .collect();
                let mut prewrite = PrewriteRequest::default();
                prewrite.set_context(ctx.clone());
                prewrite.set_mutations(mutations.into());
                prewrite.set_primary_lock(key(0));
                prewrite.set_start_version(start_ts);
                prewrite.set_lock_ttl(3000);
                prewrite.set_txn_size(keys as u64);
                let mut req = BatchCommandsRequestRequest::default();
                req.set_prewrite(prewrite);
                let resp = self.call(req);
                let resp = resp.get_prewrite();
                assert!(
                    !resp.has_region_error() && resp.get_errors().is_empty(),
                    "{:?}",
                    resp
                );

                let mut commit = CommitRequest::default();
                commit.set_context(ctx);
                commit.set_keys((0..keys).map(key).collect::<Vec<_>>().into());
                commit.set_start_version(start_ts);
                commit.set_commit_version(self.cluster.get_ts().into_inner());
                let mut req = BatchCommandsRequestRequest::default();
                req.set_commit(commit);
                let resp = self.call(req);
                let resp = resp.get_commit();
                assert!(!resp.has_region_error() && !resp.has_error(), "{:?}", resp);
            }
        }
    }
}

const PARTS: [(&str, &[Work]); 2] = [
    (
        "request",
        &[Work::Network, Work::Forward, Work::Read, Work::Command],
    ),
    ("replication", &[Work::RaftLoop, Work::Apply]),
];

/// Allocations, bytes, polls, hand-offs and waits of `works` since the process
/// started.
fn costs(works: &[Work]) -> [u64; 5] {
    works
        .iter()
        .map(|work| of(*work))
        .fold([0; 5], |[a, b, p, h, w], cost| {
            [
                a + cost.allocations,
                b + cost.bytes,
                p + cost.polls,
                h + cost.hand_offs,
                w + cost.waits,
            ]
        })
}

/// Not counted: what the Raft log's own threads do.
#[test]
fn test_requests_stay_within_their_budgets() {
    test_util::init_log_for_test();
    let node_id = alloc_node_id();
    let mut cluster = ServerCluster::new(vec![node_id], |_, conf| {
        conf.server.shared_worker_count = 2;
        // The test cluster takes some settings at random. What a read costs may not
        // depend on them, so it has the value cache of a store by default: none.
        conf.kvengine.value_cache_capacity = AbsoluteOrPercentSize::Abs(ReadableSize(0));
        conf.kvengine.value_cache_double_check = false;
    });
    let mut client = Client::new(&cluster, node_id);
    // The key that is read is in the memtable, whatever was flushed before.
    client.run(Request::Write(10));
    let goroutines = std::env::var("CSE_SHARED_GOROUTINES").is_ok_and(|on| on == "1");
    let (mut report, mut over) = (String::new(), String::new());
    for (request, budget) in SHAPES {
        for _ in 0..WARM_UPS {
            client.run(*request);
        }
        // Of each part, what each group cost.
        let mut groups = PARTS.map(|_| Vec::new());
        for _ in 0..GROUPS {
            let before = PARTS.map(|(_, works)| costs(works));
            for _ in 0..RUNS {
                client.run(*request);
            }
            for ((groups, before), (_, works)) in groups.iter_mut().zip(before).zip(PARTS) {
                let after = costs(works);
                groups.push([0, 1, 2, 3, 4].map(|i| (after[i] - before[i]) as f64 / RUNS as f64));
            }
        }
        writeln!(report, "{:?}", request).unwrap();
        let (budget_polls, budget_hand_offs) = (budget.polls, budget.hand_offs);
        let (mut hand_offs, mut waits) = (0.0, 0.0);
        for (((part, _), budget), groups) in PARTS
            .into_iter()
            .zip([budget.request, budget.replication])
            .zip(groups)
        {
            let [allocations, bytes, polls, handed, waited] = [0, 1, 2, 3, 4].map(|i| {
                let mut of_groups: Vec<_> = groups.iter().map(|group| group[i]).collect();
                of_groups.sort_by(f64::total_cmp);
                (of_groups[GROUPS / 2], of_groups[0], of_groups[GROUPS - 1])
            });
            hand_offs += handed.0;
            waits += waited.0;
            writeln!(
                report,
                "  {}: ({:.0}, {:.0}), {:.2} polls; groups {:.0} to {:.0}, {:.0} to {:.0}, {:.2} to {:.2}",
                part,
                allocations.0,
                bytes.0,
                polls.0,
                allocations.1,
                allocations.2,
                bytes.1,
                bytes.2,
                polls.1,
                polls.2
            )
            .unwrap();
            // Not a whole number: a poll may take up two things at once, and the
            // connection has a few polls of its own.
            let polls_budget = budget_polls[usize::from(goroutines)];
            if *part == "request" && polls.0 >= (polls_budget + 1) as f64 {
                writeln!(
                    over,
                    "{:?} polls: {:.2}, budget {}",
                    request, polls.0, polls_budget
                )
                .unwrap();
            }
            for (what, used, budget, room, spare) in [
                (
                    "allocations",
                    allocations.0,
                    budget.0,
                    COUNT_ROOM,
                    COUNT_SPARE,
                ),
                ("bytes", bytes.0, budget.1, BYTES_ROOM, BYTES_SPARE),
            ] {
                if used > (budget + budget * room / 100 + spare) as f64 {
                    writeln!(
                        over,
                        "{:?} {} {}: {:.0}, budget {} + {}%",
                        request, part, what, used, budget, room
                    )
                    .unwrap();
                }
            }
        }
        writeln!(
            report,
            "  {:.2} hand-offs, {:.2} waits inside a poll",
            hand_offs, waits
        )
        .unwrap();
        // A request that goes through one thread more is what the shared workers
        // are there to prevent. Not a whole number: 2.05 to 2.2 were measured
        // where the budget is 2.
        if hand_offs >= (budget_hand_offs + 1) as f64 {
            writeln!(
                over,
                "{:?} hand-offs: {:.2}, budget {}",
                request, hand_offs, budget_hand_offs
            )
            .unwrap();
        }
        // Nor may a request make its worker wait.
        if waits > 0.0 {
            writeln!(over, "{:?} waits inside a poll: {:.2}", request, waits).unwrap();
        }
    }
    println!("{}", report);
    cluster.stop();
    assert!(
        over.is_empty(),
        "requests exceed their budgets:\n{}\ntoday's costs:\n{}",
        over,
        report
    );
}
