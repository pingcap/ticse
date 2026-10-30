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

use std::{sync::mpsc, time::Duration};

use cdc::{Task, Validate};
use futures::executor::block_on;
use kvproto::{
    cdcpb::EventLogType,
    kvrpcpb::{ApiVersion, Mutation, Op},
};
use pd_client::PdClient;
use tikv_util::worker::Scheduler;
use txn_types::TimeStamp;

use crate::{TestSuite, get_ready_region, new_event_feed, subscribe_until_initialized};

const ENDPOINT_TASK_TIMEOUT: Duration = Duration::from_secs(10);

fn wait_for_endpoint_tasks(scheduler: &Scheduler<Task>, region_id: u64) {
    let (tx, rx) = mpsc::sync_channel(1);
    scheduler
        .schedule(Task::Validate(Validate::Region(
            region_id,
            Box::new(move |_| tx.send(()).unwrap()),
        )))
        .unwrap();
    rx.recv_timeout(ENDPOINT_TASK_TIMEOUT).unwrap();
}

fn reserve_timestamp_window(suite: &TestSuite) -> TimeStamp {
    let current_ts = block_on(suite.cluster.pd_client().get_tso()).unwrap();
    suite.set_tso(TimeStamp::compose(current_ts.physical() + 10_000, 0));
    block_on(suite.cluster.pd_client().get_tso()).unwrap()
}

fn put_mutation(key: &[u8]) -> Mutation {
    let mut mutation = Mutation::default();
    mutation.set_op(Op::Put);
    mutation.key = key.to_vec();
    mutation.value = b"value".to_vec();
    mutation
}

#[test]
fn test_endpoint_multibatch_before_min_ts_clamps_resolved_ts_at_prewrite_lock() {
    let mut suite = TestSuite::new(1, ApiVersion::V2);
    let key = b"xkey-multibatch-first".to_vec();
    let region_id = get_ready_region(&mut suite, &key).get_id();
    let node_id = suite
        .cluster
        .leader_of_region(region_id)
        .unwrap()
        .get_store_id();
    let scheduler = suite.endpoints[&node_id].clone();
    let req = suite.new_changedata_request(region_id);
    let (mut req_tx, event_feed, receive_event) =
        new_event_feed(suite.get_region_cdc_client(region_id));
    subscribe_until_initialized(
        &mut req_tx,
        receive_event.as_ref(),
        &req,
        "test_endpoint_multibatch_before_min_ts_clamps_resolved_ts_at_prewrite_lock",
    );
    wait_for_endpoint_tasks(&scheduler, region_id);

    let start_ts = TimeStamp::from(reserve_timestamp_window(&suite).into_inner() + 1_000);
    let min_ts = TimeStamp::from(start_ts.into_inner() + 1_000);
    suite.must_kv_prewrite(region_id, vec![put_mutation(&key)], key.clone(), start_ts);
    // This marker proves the real prewrite MultiBatch reached the endpoint first.
    wait_for_endpoint_tasks(&scheduler, region_id);

    scheduler
        .schedule(Task::MinTs {
            regions: vec![region_id],
            min_ts,
            current_ts: min_ts,
        })
        .unwrap();
    // This marker proves the MinTs was handled after the prewrite MultiBatch.
    wait_for_endpoint_tasks(&scheduler, region_id);

    // Every resolved-ts event read after the MinTs barrier must respect the
    // prewrite lock, so a stale pre-subscription event cannot mask a clamp
    // regression. The lock is never resolved in this test, so no legitimate
    // event can exceed start_ts.
    let mut resolved_ts_events = 0;
    for _ in 0..10 {
        let event = receive_event(true);
        if let Some(resolved_ts) = event.resolved_ts.as_ref() {
            resolved_ts_events += 1;
            assert!(
                resolved_ts.ts <= start_ts.into_inner(),
                "resolved ts advanced past the prewrite lock: {} > {}",
                resolved_ts.ts,
                start_ts.into_inner()
            );
        }
    }
    assert!(
        resolved_ts_events > 0,
        "endpoint did not emit a resolved timestamp after MinTs"
    );

    drop(req_tx);
    drop(event_feed);
    suite.stop();
}

#[test]
fn test_endpoint_min_ts_before_multibatch_keeps_resolved_ts_below_later_commit() {
    let mut suite = TestSuite::new(1, ApiVersion::V2);
    let key = b"xkey-min-ts-first".to_vec();
    let region_id = get_ready_region(&mut suite, &key).get_id();
    let node_id = suite
        .cluster
        .leader_of_region(region_id)
        .unwrap()
        .get_store_id();
    let scheduler = suite.endpoints[&node_id].clone();
    let req = suite.new_changedata_request(region_id);
    let (mut req_tx, event_feed, receive_event) =
        new_event_feed(suite.get_region_cdc_client(region_id));
    subscribe_until_initialized(
        &mut req_tx,
        receive_event.as_ref(),
        &req,
        "test_endpoint_min_ts_before_multibatch_keeps_resolved_ts_below_later_commit",
    );
    wait_for_endpoint_tasks(&scheduler, region_id);

    let base_ts = reserve_timestamp_window(&suite);
    let min_ts = TimeStamp::from(base_ts.into_inner() + 1_000);
    let start_ts = TimeStamp::from(min_ts.into_inner() + 1_000);
    let commit_ts = TimeStamp::from(start_ts.into_inner() + 1_000);
    assert!(min_ts < commit_ts);

    scheduler
        .schedule(Task::MinTs {
            regions: vec![region_id],
            min_ts,
            current_ts: min_ts,
        })
        .unwrap();
    wait_for_endpoint_tasks(&scheduler, region_id);

    let resolved_ts = (0..10)
        .find_map(|_| {
            receive_event(true)
                .resolved_ts
                .as_ref()
                .and_then(|resolved_ts| {
                    assert!(
                        resolved_ts.ts <= min_ts.into_inner(),
                        "resolved ts exceeded the explicitly scheduled MinTs: {} > {}",
                        resolved_ts.ts,
                        min_ts.into_inner()
                    );
                    (resolved_ts.ts == min_ts.into_inner()).then_some(resolved_ts.ts)
                })
        })
        .expect("endpoint did not emit the explicitly scheduled resolved timestamp");

    suite.must_kv_prewrite(region_id, vec![put_mutation(&key)], key.clone(), start_ts);
    suite.must_kv_commit(region_id, vec![key.clone()], start_ts, commit_ts);
    // This marker proves both real MultiBatch tasks were handled after MinTs.
    wait_for_endpoint_tasks(&scheduler, region_id);

    let mut observed_resolved_ts = resolved_ts;
    let mut committed = false;
    for _ in 0..10 {
        let event = receive_event(true);
        if let Some(resolved_ts) = event.resolved_ts.as_ref() {
            observed_resolved_ts = resolved_ts.ts;
            assert!(
                observed_resolved_ts < commit_ts.into_inner(),
                "resolved ts reached the later commit timestamp: {observed_resolved_ts} >= {}",
                commit_ts.into_inner()
            );
        }
        for event in event.events.into_iter() {
            let Some(kvproto::cdcpb::Event_oneof_event::Entries(entries)) = event.event else {
                continue;
            };
            for row in entries.entries.into_iter() {
                if row.get_type() == EventLogType::Committed && row.get_key() == key {
                    assert_eq!(row.get_start_ts(), start_ts.into_inner());
                    assert_eq!(row.get_commit_ts(), commit_ts.into_inner());
                    assert!(observed_resolved_ts < row.get_commit_ts());
                    committed = true;
                    break;
                }
            }
        }
        if committed {
            break;
        }
    }
    assert!(committed, "endpoint did not emit the committed row");

    drop(req_tx);
    drop(event_feed);
    suite.stop();
}
