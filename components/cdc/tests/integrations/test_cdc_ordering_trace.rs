// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! The full correlation proof, including the CM-clamp assertion, requires:
//!
//! ```text
//! cargo test -p cdc --test integrations --features 'failpoints debug-trace-cdc' test_cdc_ordering_trace -- --nocapture --test-threads=1
//! ```
//!
//! The debug-only command runs a reduced proof without the clamp assertion:
//!
//! ```text
//! cargo test -p cdc --test integrations --features debug-trace-cdc test_cdc_ordering_trace -- --nocapture --test-threads=1
//! ```

use std::{sync::Mutex, time::Instant};

use futures::executor::block_on;
use kvproto::{cdcpb::EventLogType, kvrpcpb::*};
use pd_client::PdClient;
use trace_event::cdc_trace::{
    self, ApplyRowKind, CdcEventPayload, CdcTraceEvent, CmLockAction, DelegateLockAction,
    KeyIdentity, MinTsPdResult, MinTsStage, MultiBatchStage, SinkKind, SinkResult, TxnCommandKind,
};
use txn_types::Key;

use crate::{TestSuite, get_ready_region, new_event_feed, subscribe_until_initialized};

static TRACE_TEST_SERIAL: Mutex<()> = Mutex::new(());

fn event_sequence(events: &[CdcTraceEvent], predicate: impl Fn(&CdcEventPayload) -> bool) -> u64 {
    events
        .iter()
        .find(|event| predicate(&event.payload))
        .unwrap_or_else(|| panic!("missing CDC trace event in {events:#?}"))
        .sequence
}

#[cfg(feature = "failpoints")]
fn drain_until(
    events: &mut Vec<CdcTraceEvent>,
    predicate: impl Fn(&CdcTraceEvent) -> bool,
    timeout: std::time::Duration,
) -> Option<u64> {
    let wait_started = Instant::now();
    loop {
        events.extend(cdc_trace::drain_sorted());
        if let Some(event) = events.iter().find(|event| predicate(event)) {
            return Some(event.sequence);
        }
        if wait_started.elapsed() >= timeout {
            return None;
        }
        std::thread::yield_now();
    }
}

#[test]
fn test_cdc_ordering_trace_correlates_transaction_to_resolved_sink() {
    let _serial = TRACE_TEST_SERIAL.lock().unwrap();
    #[cfg(feature = "failpoints")]
    let _fail_scenario = fail::FailScenario::setup();
    cdc_trace::set_cdc_trace_recorder(16_384);
    let mut suite = TestSuite::new(1, ApiVersion::V2);
    let region = get_ready_region(&mut suite, b"xkey0");
    let region_id = region.id;
    let req = suite.new_changedata_request(region_id);
    let request_id = req.request_id;
    let (mut req_tx, _event_feed, receive_event) =
        new_event_feed(suite.get_region_cdc_client(region_id));
    subscribe_until_initialized(
        &mut req_tx,
        receive_event.as_ref(),
        &req,
        "test_cdc_ordering_trace_correlates_transaction_to_resolved_sink initial subscribe",
    );
    cdc_trace::drain_sorted();

    let key = b"xkey-ordering-trace".to_vec();
    let key_identity = KeyIdentity::from_encoded(Key::from_raw(&key).as_encoded());
    let start_ts = block_on(suite.cluster.pd_client().get_tso()).unwrap();
    let mut mutation = Mutation::default();
    mutation.set_op(Op::Put);
    mutation.key = key.clone();
    mutation.value = b"value".to_vec();
    let mut prewrite_req = PrewriteRequest::default();
    prewrite_req.set_context(suite.get_context(region_id));
    prewrite_req.mut_mutations().push(mutation);
    prewrite_req.primary_lock = key.clone();
    prewrite_req.start_version = start_ts.into_inner();
    prewrite_req.lock_ttl = 3_000;
    prewrite_req.min_commit_ts = start_ts.next().into_inner();
    prewrite_req.use_async_commit = true;
    let mut events = Vec::new();
    #[cfg(feature = "failpoints")]
    let prewrite_resp = {
        fail::cfg("txn::prewrite_process_write_finish", "pause").unwrap();
        let prewrite_client = suite.get_tikv_client(region_id);
        std::thread::scope(|scope| {
            let prewrite_task = scope.spawn(move || prewrite_client.kv_prewrite(&prewrite_req));
            let timeout = std::time::Duration::from_secs(60);
            let cm_insert = drain_until(
                &mut events,
                |event| {
                    matches!(event.payload, CdcEventPayload::CmLock {
                        action: CmLockAction::Inserted,
                        key: event_key,
                        new_start_ts: Some(event_start_ts),
                        ..
                    } if event_key == key_identity && event_start_ts == start_ts.into_inner())
                },
                timeout,
            );
            let cm_clamp = cm_insert.and_then(|cm_insert| {
                drain_until(
                    &mut events,
                    |event| {
                        event.sequence > cm_insert
                            && matches!(event.payload, CdcEventPayload::MinTs {
                                stage: MinTsStage::PdResult,
                                pd_result: MinTsPdResult::Success,
                                cm_min_lock_ts: Some(cm_lock_ts),
                                final_min_ts,
                                ..
                            } if cm_lock_ts == start_ts.into_inner()
                                && final_min_ts == start_ts.into_inner())
                    },
                    timeout,
                )
            });
            fail::cfg("txn::prewrite_process_write_finish", "off").unwrap();
            let response = prewrite_task.join().unwrap().unwrap();
            let cm_insert = cm_insert.unwrap_or_else(|| {
                panic!("timed out waiting for prewrite CM lock insertion in {events:#?}")
            });
            let cm_clamp = cm_clamp.unwrap_or_else(|| {
                panic!(
                    "timed out waiting for MinTs PdResult clamped by the live prewrite CM lock in {events:#?}"
                )
            });
            assert!(cm_insert < cm_clamp);
            response
        })
    };
    #[cfg(not(feature = "failpoints"))]
    let prewrite_resp = suite
        .get_tikv_client(region_id)
        .kv_prewrite(&prewrite_req)
        .unwrap();
    assert!(!prewrite_resp.has_region_error(), "{prewrite_resp:?}");
    assert!(prewrite_resp.errors.is_empty(), "{prewrite_resp:?}");

    let wait_started = Instant::now();
    loop {
        let event = receive_event(true);
        if event
            .resolved_ts
            .as_ref()
            .is_some_and(|resolved| resolved.ts == start_ts.into_inner())
        {
            break;
        }
        assert!(
            wait_started.elapsed() < std::time::Duration::from_secs(60),
            "timed out waiting for the prewrite lock to clamp resolved-ts"
        );
    }

    let commit_ts = block_on(suite.cluster.pd_client().get_tso()).unwrap();
    suite.must_kv_commit(region_id, vec![key], start_ts, commit_ts);
    let wait_started = Instant::now();
    let mut saw_commit = false;
    loop {
        let event = receive_event(true);
        saw_commit |= event.events.iter().any(|event| {
            event.event.as_ref().is_some_and(|entries| match entries {
                kvproto::cdcpb::Event_oneof_event::Entries(entries) => entries
                    .entries
                    .iter()
                    .any(|entry| entry.r_type == EventLogType::Committed),
                kvproto::cdcpb::Event_oneof_event::Admin(_)
                | kvproto::cdcpb::Event_oneof_event::Error(_)
                | kvproto::cdcpb::Event_oneof_event::ResolvedTs(_)
                | kvproto::cdcpb::Event_oneof_event::LongTxn(_) => false,
            })
        });
        if saw_commit
            && event
                .resolved_ts
                .as_ref()
                .is_some_and(|resolved| resolved.ts > commit_ts.into_inner())
        {
            break;
        }
        assert!(
            wait_started.elapsed() < std::time::Duration::from_secs(60),
            "timed out waiting for committed and resolved events"
        );
    }

    suite.stop();
    events.extend(cdc_trace::drain_sorted());
    assert!(
        events
            .windows(2)
            .all(|pair| pair[0].sequence < pair[1].sequence)
    );

    let prewrite_ingress = event_sequence(&events, |payload| {
        matches!(payload, CdcEventPayload::TxnCommand { region_id: event_region, kind: TxnCommandKind::Prewrite, key: Some(event_key), start_ts: event_start_ts, .. }
            if *event_region == region_id && *event_key == key_identity && *event_start_ts == start_ts.into_inner())
    });
    let cm_insert = event_sequence(&events, |payload| {
        matches!(payload, CdcEventPayload::CmLock { action: CmLockAction::Inserted, key: event_key, new_start_ts: Some(event_start_ts), .. }
            if *event_key == key_identity && *event_start_ts == start_ts.into_inner())
    });
    let apply_prewrite = event_sequence(&events, |payload| {
        matches!(payload, CdcEventPayload::ApplyCommand { region_id: event_region, row_kind: ApplyRowKind::Prewrite, key: event_key, start_ts: event_start_ts, .. }
            if *event_region == region_id && *event_key == key_identity && *event_start_ts == start_ts.into_inner())
    });
    let delegate_insert = event_sequence(&events, |payload| {
        matches!(payload, CdcEventPayload::DelegateLock { action: DelegateLockAction::EffectiveInsert, region_id: event_region, key: event_key, start_ts: event_start_ts, .. }
            if *event_region == region_id && *event_key == key_identity && *event_start_ts == start_ts.into_inner())
    });
    let commit_ingress = event_sequence(&events, |payload| {
        matches!(payload, CdcEventPayload::TxnCommand { region_id: event_region, kind: TxnCommandKind::Commit, key: Some(event_key), start_ts: event_start_ts, commit_ts: Some(event_commit_ts), .. }
            if *event_region == region_id && *event_key == key_identity && *event_start_ts == start_ts.into_inner() && *event_commit_ts == commit_ts.into_inner())
    });
    let cm_remove = event_sequence(&events, |payload| {
        matches!(payload, CdcEventPayload::CmLock { action: CmLockAction::RemovedByGuardDrop | CmLockAction::RemovedByClosure, key: event_key, prior_start_ts: Some(event_start_ts), .. }
            if *event_key == key_identity && *event_start_ts == start_ts.into_inner())
    });
    let (apply_commit, cdc_id, apply_index, apply_term) = events
        .iter()
        .find_map(|event| match event.payload {
            CdcEventPayload::ApplyCommand {
                region_id: event_region,
                cdc_id,
                index,
                term,
                row_kind: ApplyRowKind::Commit,
                key: event_key,
                start_ts: event_start_ts,
                commit_ts: Some(event_commit_ts),
                ..
            } if event_region == region_id
                && event_key == key_identity
                && event_start_ts == start_ts.into_inner()
                && event_commit_ts == commit_ts.into_inner() =>
            {
                Some((event.sequence, cdc_id, index, term))
            }
            _ => None,
        })
        .unwrap_or_else(|| panic!("missing applied commit in {events:#?}"));
    assert!(apply_term > 0);
    let applied_batch = events
        .iter()
        .find(|event| {
            matches!(event.payload, CdcEventPayload::MultiBatch { stage: MultiBatchStage::Applied, region_id: event_region, batch_cdc_id, current_cdc_id, first_index, last_index, .. }
                if event_region == region_id && batch_cdc_id == cdc_id && current_cdc_id == cdc_id && first_index <= apply_index && apply_index <= last_index)
        })
        .unwrap_or_else(|| panic!("missing applied MultiBatch in {events:#?}"));
    let task_sequence = match applied_batch.payload {
        CdcEventPayload::MultiBatch { task_sequence, .. } => task_sequence,
        _ => unreachable!(),
    };
    assert_eq!(
        events
            .iter()
            .filter_map(|event| match event.payload {
                CdcEventPayload::MultiBatch {
                    stage,
                    task_sequence: event_task,
                    ..
                } if event.sequence == task_sequence || event_task == task_sequence => Some(stage),
                _ => None,
            })
            .collect::<Vec<_>>(),
        [
            MultiBatchStage::EnqueueAttempt,
            MultiBatchStage::Enqueued,
            MultiBatchStage::Dequeued,
            MultiBatchStage::Applied,
        ]
    );
    let delegate_remove = event_sequence(&events, |payload| {
        matches!(payload, CdcEventPayload::DelegateLock { action: DelegateLockAction::EffectiveRemove, region_id: event_region, cdc_id: event_cdc_id, key: event_key, start_ts: event_start_ts, .. }
            if *event_region == region_id && *event_cdc_id == cdc_id && *event_key == key_identity && *event_start_ts == start_ts.into_inner())
    });
    let (committed_sink, committed_conn_id) = events
        .iter()
        .find_map(|event| match event.payload {
            CdcEventPayload::Sink {
                kind: SinkKind::Committed,
                conn_id,
                request_id: event_request,
                region_id: event_region,
                min_ts,
                max_ts,
                result: SinkResult::Accepted,
                ..
            } if event_request == request_id
                && event_region == region_id
                && min_ts == commit_ts.into_inner()
                && max_ts == commit_ts.into_inner() =>
            {
                Some((event.sequence, conn_id))
            }
            _ => None,
        })
        .unwrap_or_else(|| panic!("missing committed sink event in {events:#?}"));
    let (
        min_ts_advanced,
        min_ts_task,
        conn_id,
        resolved_ts,
        advanced_pd_current_ts,
        advanced_final_min_ts,
        delegate_min_lock_ts,
        previous_advanced_to,
        computed_advanced_to,
    ) = events
        .iter()
        .find_map(|event| match event.payload {
            CdcEventPayload::MinTs {
                task_sequence,
                stage: MinTsStage::Advanced,
                region_id: event_region,
                conn_id,
                request_id: event_request,
                pd_current_ts,
                final_min_ts,
                delegate_min_lock_ts,
                previous_advanced_to,
                computed_advanced_to,
                final_advanced_to,
                ..
            } if event_region == region_id
                && event_request == request_id
                && final_advanced_to > commit_ts.into_inner() =>
            {
                Some((
                    event.sequence,
                    task_sequence,
                    conn_id,
                    final_advanced_to,
                    pd_current_ts,
                    final_min_ts,
                    delegate_min_lock_ts,
                    previous_advanced_to,
                    computed_advanced_to,
                ))
            }
            _ => None,
        })
        .unwrap_or_else(|| panic!("missing MinTs advancement in {events:#?}"));
    let (pd_current_ts, cm_min_lock_ts, final_min_ts) = events
        .iter()
        .find_map(|event| match event.payload {
            CdcEventPayload::MinTs {
                stage: MinTsStage::PdResult,
                pd_result: MinTsPdResult::Success,
                pd_current_ts,
                cm_min_lock_ts,
                final_min_ts,
                ..
            } if event.sequence == min_ts_task => {
                Some((pd_current_ts, cm_min_lock_ts, final_min_ts))
            }
            _ => None,
        })
        .unwrap_or_else(|| panic!("missing MinTs PD result in {events:#?}"));
    let min_ts_enqueued = event_sequence(&events, |payload| {
        matches!(payload, CdcEventPayload::MinTs { task_sequence, stage: MinTsStage::Enqueued, .. }
            if *task_sequence == min_ts_task)
    });
    let min_ts_dequeued = event_sequence(&events, |payload| {
        matches!(payload, CdcEventPayload::MinTs { task_sequence, stage: MinTsStage::Dequeued, .. }
            if *task_sequence == min_ts_task)
    });
    assert_eq!(pd_current_ts, advanced_pd_current_ts);
    assert_eq!(final_min_ts, advanced_final_min_ts);
    assert_eq!(
        final_min_ts,
        cm_min_lock_ts.map_or(pd_current_ts, |lock_ts| lock_ts.min(pd_current_ts))
    );
    assert_eq!(
        computed_advanced_to,
        delegate_min_lock_ts.map_or(final_min_ts, |lock_ts| lock_ts.min(final_min_ts))
    );
    assert_eq!(computed_advanced_to, resolved_ts);
    assert!(previous_advanced_to < computed_advanced_to);
    assert_eq!(conn_id, committed_conn_id);
    let resolved_sink = event_sequence(&events, |payload| {
        matches!(payload, CdcEventPayload::Sink { kind: SinkKind::Resolved, conn_id: event_conn, request_id: event_request, region_id: event_region, min_ts, max_ts, result: SinkResult::Accepted, .. }
            if *event_conn == conn_id && *event_request == request_id && *event_region == region_id && *min_ts == resolved_ts && *max_ts == resolved_ts)
    });

    assert!(prewrite_ingress < cm_insert);
    assert!(cm_insert < cm_remove);
    assert!(cm_remove < delegate_insert);
    assert!(delegate_insert < apply_prewrite);
    assert!(delegate_insert < commit_ingress);
    assert!(commit_ingress < apply_commit);
    assert!(delegate_remove < apply_commit);
    assert!(apply_commit < committed_sink);
    assert!(committed_sink < applied_batch.sequence);
    assert!(applied_batch.sequence < min_ts_advanced);
    assert!(min_ts_task < min_ts_enqueued);
    assert!(min_ts_enqueued < min_ts_dequeued);
    assert!(min_ts_dequeued < min_ts_advanced);
    assert!(min_ts_advanced < resolved_sink);
    cdc_trace::set_cdc_trace_recorder(0);
}
