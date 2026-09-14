// Copyright 2020 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::time::{Duration, Instant};

use api_version::{KvFormat, test_kv_format_impl};
use futures::{executor::block_on, sink::SinkExt};
use grpcio::WriteFlags;
use kvproto::{cdcpb::*, kvrpcpb::*};
use pd_client::PdClient;
use raft::eraftpb::ConfChangeType;
use test_raftstore::*;
use tikv_util::config::*;

use crate::{
    CloudTestSuiteBuilder, TestSuite, get_ready_region, must_get_equal_kvengine, new_event_feed,
    subscribe_until_initialized,
};

#[test]
fn test_stale_resolver() {
    test_kv_format_impl!(test_stale_resolver_impl<ApiV2>);
}

// Assert that both initialized and committed events are received.
// The order of the events is not guaranteed.
fn assert_initialized_and_committed(receive_event: &(dyn Fn(bool) -> ChangeDataEvent + Send)) {
    let mut committed = false;
    let mut initialized = false;
    while !committed || !initialized {
        let events = receive_event(false).events.to_vec();
        assert!(!events.is_empty());
        for event in events {
            match event.event.unwrap() {
                Event_oneof_event::Entries(es) => {
                    assert!(!es.entries.is_empty(), "{:?}", es);
                    for entry in &es.entries {
                        match entry.get_type() {
                            EventLogType::Committed => {
                                assert!(!committed, "duplicate committed event: {:?}", entry);
                                committed = true;
                            }
                            EventLogType::Initialized => {
                                assert!(!initialized, "duplicate initialized event: {:?}", entry);
                                initialized = true;
                            }
                            other => panic!("unexpected event log type {:?}: {:?}", other, entry),
                        }
                    }
                }
                Event_oneof_event::Error(e) => panic!("{:?}", e),
                other => panic!("unknown event {:?}", other),
            }
        }
    }
}

fn test_stale_resolver_impl<F: KvFormat>() {
    let mut suite = TestSuite::new(3, F::TAG);
    suite.cluster.pd_client().disable_default_operator();

    let fp = "before_schedule_resolver_ready";
    fail::cfg(fp, "pause").unwrap();

    // Close previous connection and open a new one twice time
    let region = get_ready_region(&mut suite, &[]);
    let req = suite.new_changedata_request(region.get_id());
    let (mut req_tx, event_feed_wrap, receive_event) =
        new_event_feed(suite.get_region_cdc_client(region.get_id()));
    block_on(req_tx.send((req.clone(), WriteFlags::default()))).unwrap();
    // Sleep for a while to wait the scan is done
    sleep_ms(200);

    // If tikv enable ApiV2, txn key needs to start with 'x';
    let (k, v) = ("xkey1".to_owned(), "value".to_owned());
    // Prewrite
    let start_ts = block_on(suite.cluster.pd_client().get_tso()).unwrap();
    let mut mutation = Mutation::default();
    mutation.set_op(Op::Put);
    mutation.key = k.clone().into_bytes();
    mutation.value = v.into_bytes();
    suite.must_kv_prewrite(
        region.get_id(),
        vec![mutation],
        k.clone().into_bytes(),
        start_ts,
    );

    // Block next scan
    let fp1 = "cdc_incremental_scan_start";
    fail::cfg(fp1, "pause").unwrap();
    // Close previous connection and open two new connections
    let (mut req_tx, resp_rx) = suite
        .get_region_cdc_client(region.get_id())
        .event_feed()
        .unwrap();
    event_feed_wrap.replace(Some(resp_rx));
    block_on(req_tx.send((req.clone(), WriteFlags::default()))).unwrap();
    let (mut req_tx1, resp_rx1) = suite
        .get_region_cdc_client(region.get_id())
        .event_feed()
        .unwrap();
    block_on(req_tx1.send((req, WriteFlags::default()))).unwrap();
    // Unblock the first scan
    fail::remove(fp);
    // Sleep for a while to wait the wrong resolver init
    sleep_ms(100);
    // Async commit
    let commit_ts = block_on(suite.cluster.pd_client().get_tso()).unwrap();
    let commit_resp =
        suite.async_kv_commit(region.get_id(), vec![k.into_bytes()], start_ts, commit_ts);
    // Receive Commit response
    block_on(commit_resp).unwrap();
    // Unblock all scans
    fail::remove(fp1);
    assert_initialized_and_committed(receive_event.as_ref());

    event_feed_wrap.replace(Some(resp_rx1));
    assert_initialized_and_committed(receive_event.as_ref());

    event_feed_wrap.replace(None);
    suite.stop();
}

// Resolved ts can still advance even if some regions are merged (it drops
// callback that is used to advance resolved ts).
#[test]
fn test_region_error() {
    let mut suite = CloudTestSuiteBuilder::new()
        .cfg_fun(|_, cfg| cfg.cdc.min_ts_interval = ReadableDuration::millis(100))
        .build();

    let multi_batch_fp = "cdc_before_handle_multi_batch";
    let deregister_fp = "cdc_before_handle_deregister";

    // Split region
    let region = get_ready_region(&mut suite, &[]);
    suite.cluster.must_split(&region, b"k1");
    // Subscribe source region
    let source = get_ready_region(&mut suite, b"k0");
    let mut req = suite.new_changedata_request(region.get_id());
    req.region_id = source.get_id();
    req.set_region_epoch(source.get_region_epoch().clone());
    let (mut source_tx, source_wrap, source_event) =
        new_event_feed(suite.get_region_cdc_client(source.get_id()));
    subscribe_until_initialized(
        &mut source_tx,
        source_event.as_ref(),
        &req,
        "test_region_error source subscribe",
    );
    // Subscribe target region
    let target = get_ready_region(&mut suite, b"k2");
    req.region_id = target.get_id();
    req.set_region_epoch(target.get_region_epoch().clone());
    let (mut target_tx, target_wrap, target_event) =
        new_event_feed(suite.get_region_cdc_client(target.get_id()));
    subscribe_until_initialized(
        &mut target_tx,
        target_event.as_ref(),
        &req,
        "test_region_error target subscribe",
    );
    fail::cfg(multi_batch_fp, "return").unwrap();
    fail::cfg(deregister_fp, "return").unwrap();
    sleep_ms(200);

    suite.cluster.must_merge(source.get_id(), target.get_id());
    sleep_ms(200);

    let mut last_resolved_ts = 0;
    for _ in 0..5 {
        let event = target_event(true);
        if let Some(resolved_ts) = event.resolved_ts.as_ref() {
            let ts = resolved_ts.ts;
            assert!(ts > last_resolved_ts);
            last_resolved_ts = ts;
        }
    }
    fail::remove(multi_batch_fp);
    fail::remove(deregister_fp);

    source_wrap.replace(None);
    target_wrap.replace(None);
    suite.stop();
}

#[test]
#[ignore = "It seems this cannot pass when `hibernate_regions_compatible` is disabled."]
fn test_joint_confchange() {
    let mut suite = CloudTestSuiteBuilder::new()
        .num_nodes(3)
        .cfg_fun(|_, cfg| {
            cfg.cdc.min_ts_interval = ReadableDuration::millis(100);
            #[cfg(NO_NEXT_GEN_COMPATIBLE)]
            {
                cfg.cdc.hibernate_regions_compatible = true;
            }
        })
        .presplit_magic_keyspace()
        .build();
    // It seems in next-gen, without this, must_joint_confchange fails.
    suite.cluster.pd_client().disable_default_operator();

    let receive_resolved_ts = |receive_event: &(dyn Fn(bool) -> ChangeDataEvent + Send)| {
        let mut last_resolved_ts = 0;
        let mut i = 0;
        loop {
            let event = receive_event(true);
            if let Some(resolved_ts) = event.resolved_ts.as_ref() {
                let ts = resolved_ts.ts;
                assert!(ts >= last_resolved_ts);
                last_resolved_ts = ts;
                i += 1;
            }
            if i > 10 {
                break;
            }
        }
    };

    let deregister_fp = "cdc_before_handle_deregister";
    fail::cfg(deregister_fp, "return").unwrap();

    suite.cluster.must_put(b"xkeyk1", b"v1");
    let region = get_ready_region(&mut suite, b"xkeyk1");
    region.peers.iter().map(|p| p.store_id).for_each(|i| {
        must_get_equal_kvengine(
            &suite.cluster.get_engine(i).right().unwrap(),
            region.id,
            b"xkeyk1",
            b"v1",
        )
    });

    let region = get_ready_region(&mut suite, b"k1");
    let peers = region.get_peers();
    assert_eq!(peers.len(), 3);
    suite
        .cluster
        .must_transfer_leader(region.get_id(), peers[0].clone());

    let req = suite.new_changedata_request(region.get_id());
    let (mut req_tx, event_feed_wrap, receive_event) =
        new_event_feed(suite.get_region_cdc_client(region.get_id()));
    subscribe_until_initialized(
        &mut req_tx,
        receive_event.as_ref(),
        &req,
        "test_joint_confchange initial subscribe",
    );
    receive_resolved_ts(&receive_event);

    suite.cluster.stop_node(peers[1].get_store_id());
    receive_resolved_ts(&receive_event);
    suite.cluster.run_node(peers[1].get_store_id());

    let confchanges = vec![(
        ConfChangeType::AddLearnerNode,
        new_learner_peer(peers[2].store_id, peers[2].id),
    )];
    suite
        .cluster
        .pd_client()
        .must_joint_confchange(region.get_id(), confchanges);
    receive_resolved_ts(&receive_event);

    suite.cluster.stop_node(peers[1].get_store_id());
    let update_region_fp = "change_peer_after_update_region";
    fail::cfg(update_region_fp, "pause").unwrap();
    let confchanges = vec![
        (
            ConfChangeType::AddLearnerNode,
            new_learner_peer(peers[1].store_id, peers[1].id),
        ),
        (ConfChangeType::AddNode, peers[2].clone()),
    ];
    suite
        .cluster
        .pd_client()
        .joint_confchange(region.get_id(), confchanges);
    sleep_ms(500);
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        receive_resolved_ts(&receive_event);
        tx.send(()).unwrap();
    });
    rx.recv_timeout(Duration::from_secs(2)).unwrap_err();

    fail::remove(update_region_fp);
    fail::remove(deregister_fp);

    event_feed_wrap.replace(None);
    suite.stop();
}

// A transient `pd_client.get_min_tso()` error must not violate CDC timestamp
// correctness: while the endpoint falls back to a zero candidate, emitted
// resolved ts values stay monotonic; after the failure stops, advancement
// resumes on the same feed; and a committed entry stays ahead of every
// resolved ts already observed on that feed.
//
// The proof of failure injection is behavioral rather than a fixed sleep:
// with a healthy `get_min_tso`, every 100 ms min-ts tick allocates a fresh
// TSO, so the resolved ts emitted on a quiet one-node feed strictly increases
// at every tick (see `test_region_error`). When `cdc_get_min_tso_error`
// forces the error branch, the zero candidate can never advance a
// downstream's `advanced_to` (`Delegate::on_min_ts` keeps it when the
// candidate is not greater), so the feed keeps emitting the same resolved ts
// at every tick. Consecutive identical resolved ts values can therefore only
// come from the injected error branch.
//
// The failpoint is configured with `return` instead of a callback action on
// purpose: a callback action never produces a value from `fail::eval` (the
// fail crate runs the callback and yields `None`), so a callback-configured
// failpoint could never drive the injected error branch.
#[test]
fn test_get_min_tso_error_preserves_resolved_ts_correctness() {
    let mut suite = CloudTestSuiteBuilder::new().build();

    // Subscribe a one-node feed and wait until the region is initialized.
    let region = get_ready_region(&mut suite, &[]);
    let req = suite.new_changedata_request(region.get_id());
    let (mut req_tx, event_feed_wrap, receive_event) =
        new_event_feed(suite.get_region_cdc_client(region.get_id()));
    subscribe_until_initialized(
        &mut req_tx,
        receive_event.as_ref(),
        &req,
        "test_get_min_tso_error_preserves_resolved_ts_correctness subscribe",
    );

    let mut tracker = ResolvedTsTracker::default();

    // Baseline: the healthy feed must emit a nonzero, strictly increasing
    // resolved ts before any failure is injected.
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut increases = 0;
    while increases < 2 {
        let event = recv_meaningful(&receive_event, deadline).unwrap_or_else(|| {
            panic!(
                "timed out waiting for a healthy resolved ts, max observed = {}",
                tracker.max
            )
        });
        panic_on_error_event(&event, "baseline");
        for ts in resolved_ts_values(&event) {
            if tracker.observe(ts, "baseline") {
                increases += 1;
            }
        }
    }
    assert!(
        tracker.max > 0,
        "baseline resolved ts must be nonzero, max observed = {}",
        tracker.max
    );

    // Inject repeated `get_min_tso` failures. The RAII guard removes the
    // failpoint on drop, even if an assertion below panics.
    let guard = FailpointGuard::new("cdc_get_min_tso_error", "return");
    // At most one min-ts tick can be in flight with a real TSO when the guard
    // is installed; afterwards every tick takes the injected error branch and
    // emits a resolved ts equal to the frozen maximum. Three consecutive
    // frozen events prove repeated injected failures and that
    // `RegisterMinTsEvent` keeps rescheduling.
    let deadline = Instant::now() + Duration::from_secs(10);
    while tracker.frozen_streak < 3 {
        let event = recv_meaningful(&receive_event, deadline).unwrap_or_else(|| {
            panic!(
                "timed out waiting for the injected get_min_tso error to freeze resolved ts, \
                 max observed = {}, frozen streak = {}",
                tracker.max, tracker.frozen_streak
            )
        });
        panic_on_error_event(&event, "injected failure");
        for ts in resolved_ts_values(&event) {
            tracker.observe(ts, "injected failure");
        }
    }

    // Commit a normal transaction with ordinary PD TSO allocation while
    // `get_min_tso` keeps failing, and consume the feed in delivery order
    // until the matching Commit or Committed row appears.
    let (k, v) = (b"xkey_cdc_get_min_tso_error".to_vec(), b"value".to_vec());
    let start_ts = block_on(suite.cluster.pd_client().get_tso()).unwrap();
    let mut mutation = Mutation::default();
    mutation.set_op(Op::Put);
    mutation.key = k.clone();
    mutation.value = v;
    suite.must_kv_prewrite(region.get_id(), vec![mutation], k.clone(), start_ts);
    let commit_ts = block_on(suite.cluster.pd_client().get_tso()).unwrap();
    suite.must_kv_commit(region.get_id(), vec![k.clone()], start_ts, commit_ts);

    let deadline = Instant::now() + Duration::from_secs(10);
    let commit_row = loop {
        let event = recv_meaningful(&receive_event, deadline).unwrap_or_else(|| {
            panic!(
                "timed out waiting for the commit entry, max resolved ts = {}, \
                 start ts = {:?}, commit ts = {:?}",
                tracker.max, start_ts, commit_ts
            )
        });
        panic_on_error_event(&event, "commit ordering");
        // Compare the commit row only with resolved ts values delivered
        // strictly earlier on the same feed, so check the row before
        // observing resolved ts carried by the same message.
        if let Some(row) = find_commit_row(&event, start_ts.into_inner(), commit_ts.into_inner()) {
            break row;
        }
        for ts in resolved_ts_values(&event) {
            tracker.observe(ts, "commit ordering");
        }
    };
    // The committed entry must stay ahead of every resolved ts observed
    // earlier on this feed. An intermittent failure of this assertion is the
    // known apply-to-CDC ordering race tracked by
    // https://github.com/tidbcloud/cloud-storage-engine/issues/6299 and is
    // intentionally not fixed by this change.
    assert!(
        commit_row.commit_ts > tracker.max,
        "commit ts {} must be greater than the maximum resolved ts {} observed earlier on the \
         same feed; an intermittent failure here is the known flaky issue #6299, start ts = {:?}",
        commit_row.commit_ts,
        tracker.max,
        start_ts
    );

    // Recovery: dropping the guard restores the real `get_min_tso`; the same
    // feed must advance past the pre-recovery maximum without reconnecting.
    drop(guard);
    let max_before_recovery = tracker.max;
    let deadline = Instant::now() + Duration::from_secs(10);
    while tracker.max == max_before_recovery {
        let event = recv_meaningful(&receive_event, deadline).unwrap_or_else(|| {
            panic!(
                "timed out waiting for resolved ts to advance after recovery, \
                 max observed = {}, frozen streak = {}",
                tracker.max, tracker.frozen_streak
            )
        });
        panic_on_error_event(&event, "recovery");
        for ts in resolved_ts_values(&event) {
            tracker.observe(ts, "recovery");
        }
    }

    event_feed_wrap.replace(None);
    drop(req_tx);
    suite.stop();
}

// Removes the named failpoint on drop, even when a test assertion panics.
struct FailpointGuard(&'static str);

impl FailpointGuard {
    fn new(name: &'static str, actions: &str) -> Self {
        fail::cfg(name, actions).unwrap();
        Self(name)
    }
}

impl Drop for FailpointGuard {
    fn drop(&mut self) {
        fail::remove(self.0);
    }
}

// Tracks the maximum resolved ts observed on a feed in delivery order and
// enforces that resolved ts never decreases.
#[derive(Default)]
struct ResolvedTsTracker {
    max: u64,
    // Number of consecutive resolved ts values equal to `max`.
    frozen_streak: u64,
}

impl ResolvedTsTracker {
    // Observes one resolved ts; returns whether it advanced the maximum.
    fn observe(&mut self, ts: u64, phase: &str) -> bool {
        assert!(
            ts >= self.max,
            "resolved ts must not decrease, phase = {}, previous max = {}, observed = {}",
            phase,
            self.max,
            ts
        );
        if ts == self.max {
            self.frozen_streak += 1;
            false
        } else {
            self.frozen_streak = 0;
            self.max = ts;
            true
        }
    }
}

// Polls the feed until the next meaningful event or `deadline`. The harness
// yields an empty default event on its internal receive timeout; those are
// retried until the deadline. Returns `None` on deadline expiry so the caller
// can fail with phase-specific diagnostics. The deadline is checked before
// every poll because a lively feed would otherwise starve it forever.
fn recv_meaningful(
    receive_event: &(dyn Fn(bool) -> ChangeDataEvent + Send),
    deadline: Instant,
) -> Option<ChangeDataEvent> {
    loop {
        if Instant::now() >= deadline {
            return None;
        }
        let event = receive_event(true);
        if event.has_resolved_ts() || !event.events.is_empty() {
            return Some(event);
        }
    }
}

// Panics if the event carries a CDC error event.
fn panic_on_error_event(event: &ChangeDataEvent, phase: &str) {
    for e in &event.events {
        if let Some(Event_oneof_event::Error(err)) = e.event.as_ref() {
            panic!(
                "unexpected cdc error event, phase = {}, error = {:?}",
                phase, err
            );
        }
    }
}

// Collects resolved ts values carried by the event, both inside batched
// inner events and at the top level.
fn resolved_ts_values(event: &ChangeDataEvent) -> Vec<u64> {
    let mut values = Vec::new();
    for e in &event.events {
        if let Some(Event_oneof_event::ResolvedTs(ts)) = e.event.as_ref() {
            values.push(*ts);
        }
    }
    if let Some(resolved) = event.resolved_ts.as_ref() {
        values.push(resolved.ts);
    }
    values
}

// Finds the Commit or Committed row of the transaction identified by
// `start_ts` and `commit_ts` in the event, if any. Rows are matched by
// timestamps rather than by key because the key bytes in an entry depend on
// the keyspace encoding of the suite.
fn find_commit_row(event: &ChangeDataEvent, start_ts: u64, commit_ts: u64) -> Option<EventRow> {
    for e in &event.events {
        if let Some(Event_oneof_event::Entries(entries)) = e.event.as_ref() {
            for row in &entries.entries {
                if row.start_ts == start_ts
                    && row.commit_ts == commit_ts
                    && matches!(
                        row.get_type(),
                        EventLogType::Commit | EventLogType::Committed
                    )
                {
                    return Some(row.clone());
                }
            }
        }
    }
    None
}
