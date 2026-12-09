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

use std::time::{Duration, Instant};

use kvproto::{cdcpb::*, kvrpcpb::*};

use crate::{TestSuite, get_ready_region, new_event_feed, subscribe_until_initialized};

/// Absolute bound for each event wait below, so a product regression fails
/// with the last observed state instead of hanging the test.
const EVENT_WAIT_DEADLINE: Duration = Duration::from_secs(60);

/// Cover issue #6276.
#[test]
fn test_cdc_commit_ts_gt_resolved_ts_with_keyspace_group_skew() {
    // The skew's physical difference is ~4s of TSO time and total allocations
    // are far below SKEW, so the user group can never catch up mid-test.
    const BASE: u64 = 1 << 42;
    const SKEW: u64 = 1 << 30;
    const USER_GROUP: u32 = 1;
    // The keyspace id matching `presplit_magic_keyspace` used by `TestSuite`.
    const KEYSPACE_ID: u32 = u32::from_be_bytes(*b"\x00key");

    let mut suite = TestSuite::new(1, ApiVersion::V2);
    let pd = suite.pd_client.clone();

    // Put group 0 (serving the CDC endpoint's resolved-ts candidate) ahead of
    // the user keyspace's group. The lagging group must be initialized before
    // group 0 is raised: the endpoint's periodic TSO loop can otherwise take a
    // min-ts in between and raise `min_tso_floor` past BASE, panicking the
    // group 1 insertion.
    pd.set_group_tso(USER_GROUP, BASE);
    pd.set_group_tso(0, BASE + SKEW);
    pd.set_keyspace_tso_group(KEYSPACE_ID, USER_GROUP);

    let region = get_ready_region(&mut suite, b"xkey0");
    let region_id = region.id;
    let req = suite.new_changedata_request(region_id);
    let (mut req_tx, _event_feed_wrap, receive_event) =
        new_event_feed(suite.get_region_cdc_client(region_id));
    subscribe_until_initialized(
        &mut req_tx,
        receive_event.as_ref(),
        &req,
        "test_cdc_commit_ts_gt_resolved_ts_with_keyspace_group_skew initial subscribe",
    );

    // Wait for the first resolved-ts event, emitted while no prewrite lock
    // exists (`min_ts_interval` is 100ms, so this arrives quickly). This is
    // the resolved-ts the commit below falls behind.
    let wait_start = Instant::now();
    let mut max_resolved_ts = loop {
        let event = receive_event(true);
        if let Some(resolved_ts) = event.resolved_ts.as_ref() {
            break resolved_ts.ts;
        }
        assert!(
            wait_start.elapsed() <= EVENT_WAIT_DEADLINE,
            "timed out waiting for the first resolved-ts event; last event = {:?}",
            event
        );
    };

    // Ordinary 2PC with timestamps from the user keyspace's group, which lags
    // behind group 0 by construction.
    let key = b"xkeykey".to_vec();
    let start_ts = pd.get_tso_for_keyspace(KEYSPACE_ID);
    let mut prewrite_req = PrewriteRequest::default();
    prewrite_req.set_context(suite.get_context(region_id));
    let mut mutation = Mutation::default();
    mutation.set_op(Op::Put);
    mutation.key = key.clone();
    mutation.value = b"v1".to_vec();
    prewrite_req.mut_mutations().push(mutation);
    prewrite_req.primary_lock = key.clone();
    prewrite_req.start_version = start_ts.into_inner();
    // The lock only needs to live until the prompt commit below; a fixed,
    // generous ttl stays valid regardless of the cross-group skew.
    prewrite_req.lock_ttl = 3_600_000;
    let prewrite_resp = suite
        .get_tikv_client(region_id)
        .kv_prewrite(&prewrite_req)
        .unwrap();
    assert!(
        !prewrite_resp.has_region_error(),
        "{:?}",
        prewrite_resp.get_region_error()
    );
    assert!(
        prewrite_resp.errors.is_empty(),
        "{:?}",
        prewrite_resp.get_errors()
    );
    let commit_ts = pd.get_tso_for_keyspace(KEYSPACE_ID);
    suite.must_kv_commit(region_id, vec![key.clone()], start_ts, commit_ts);

    // The invariant downstream TiCDC relies on: a committed entry's commit_ts
    // exceeds every resolved-ts already emitted on the same feed.
    let wait_start = Instant::now();
    loop {
        let event = receive_event(true);
        if let Some(resolved_ts) = event.resolved_ts.as_ref() {
            max_resolved_ts = max_resolved_ts.max(resolved_ts.ts);
        }
        for event in event.events.to_vec() {
            let entries = match event.event.unwrap() {
                Event_oneof_event::Entries(entries) => entries,
                other => panic!("unknown event {:?}", other),
            };
            for entry in entries.get_entries() {
                if entry.get_key() != key.as_slice()
                    || !matches!(
                        entry.get_type(),
                        EventLogType::Commit | EventLogType::Committed
                    )
                {
                    continue;
                }
                assert!(
                    entry.get_commit_ts() > max_resolved_ts,
                    "commit_ts {} must be greater than the already emitted resolved_ts {} (issue #6276)",
                    entry.get_commit_ts(),
                    max_resolved_ts
                );
                suite.stop();
                return;
            }
        }
        assert!(
            wait_start.elapsed() <= EVENT_WAIT_DEADLINE,
            "timed out waiting for the commit event of key {:?}; last event = {:?}, max_resolved_ts = {}",
            key,
            event,
            max_resolved_ts
        );
    }
}
