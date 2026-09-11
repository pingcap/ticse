// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::time::{Duration, Instant};

use futures::executor::block_on;
use kvproto::kvrpcpb::{CommitRequest, Mutation, Op, PrewriteRequest};
use pd_client::PdClient;
use tikv_util::config::ReadableDuration;
use trace_event::cdc_trace::{
    self, ApplyRowKind, CdcEventPayload, CdcTraceEvent, CmLockAction, DelegateLockAction,
    KeyIdentity, MultiBatchStage, SinkKind, SinkResult, TxnCommandKind,
};
use txn_types::Key;

use crate::{TestSuite, get_ready_region, new_event_feed, subscribe_until_initialized};

fn drain_until(
    events: &mut Vec<CdcTraceEvent>,
    predicate: impl Fn(&CdcTraceEvent) -> bool,
) -> Option<u64> {
    let wait_started = Instant::now();
    loop {
        events.extend(cdc_trace::drain_sorted());
        if let Some(event) = events.iter().find(|event| predicate(event)) {
            return Some(event.sequence);
        }
        if wait_started.elapsed() >= Duration::from_secs(60) {
            return None;
        }
        std::thread::yield_now();
    }
}

#[test]
fn test_cdc_trace_captures_resolved_before_committed_after_lost_prewrite() {
    cdc_trace::set_cdc_trace_recorder(16_384);
    let mut suite = TestSuite::with_extra_builder_fun(1, |builder| {
        builder.cfg_fun(|_, cfg| {
            cfg.cdc.min_ts_interval = ReadableDuration::millis(20);
        })
    });
    let region = get_ready_region(&mut suite, b"xkey0");
    let region_id = region.id;
    let request = suite.new_changedata_request(region_id);
    let request_id = request.request_id;
    let (mut request_tx, _event_feed, receive_event) =
        new_event_feed(suite.get_region_cdc_client(region_id));
    subscribe_until_initialized(
        &mut request_tx,
        receive_event.as_ref(),
        &request,
        "test_cdc_trace_captures_resolved_before_committed_after_lost_prewrite initial subscribe",
    );
    cdc_trace::drain_sorted();

    let key = b"xkey-lost-prewrite".to_vec();
    let key_identity = KeyIdentity::from_encoded(Key::from_raw(&key).as_encoded());
    let start_ts = block_on(suite.cluster.pd_client().get_tso()).unwrap();
    let mut mutation = Mutation::default();
    mutation.set_op(Op::Put);
    mutation.key = key.clone();
    mutation.value = b"value".to_vec();
    let mut prewrite_request = PrewriteRequest::default();
    prewrite_request.set_context(suite.get_context(region_id));
    prewrite_request.mut_mutations().push(mutation);
    prewrite_request.primary_lock = key.clone();
    prewrite_request.start_version = start_ts.into_inner();
    prewrite_request.lock_ttl = 3_000;
    prewrite_request.min_commit_ts = start_ts.next().into_inner();
    prewrite_request.use_async_commit = true;

    fail::cfg("cdc_force_stale_multi_batch", "return").unwrap();
    let prewrite_response = suite
        .get_tikv_client(region_id)
        .kv_prewrite(&prewrite_request)
        .unwrap();
    assert!(
        !prewrite_response.has_region_error(),
        "{prewrite_response:?}"
    );
    assert!(prewrite_response.errors.is_empty(), "{prewrite_response:?}");

    let mut events = Vec::new();
    let lost_terminal_sequence = drain_until(&mut events, |event| {
        matches!(event.payload, CdcEventPayload::MultiBatch {
            stage: MultiBatchStage::DiscardedStaleCdcId,
            region_id: event_region,
            ..
        } if event_region == region_id)
    });
    fail::remove("cdc_force_stale_multi_batch");
    let lost_terminal_sequence = lost_terminal_sequence
        .unwrap_or_else(|| panic!("missing lost-prewrite terminal record in {events:#?}"));
    let lost_task_sequence = events
        .iter()
        .find_map(|event| match event.payload {
            CdcEventPayload::MultiBatch {
                task_sequence,
                stage: MultiBatchStage::DiscardedStaleCdcId,
                region_id: event_region,
                ..
            } if event.sequence == lost_terminal_sequence && event_region == region_id => {
                Some(task_sequence)
            }
            _ => None,
        })
        .unwrap();

    let commit_ts = block_on(suite.cluster.pd_client().get_tso()).unwrap();
    let mut commit_request = CommitRequest::default();
    commit_request.set_context(suite.get_context(region_id));
    commit_request.start_version = start_ts.into_inner();
    commit_request.set_keys(vec![key.clone()].into());
    commit_request.commit_version = commit_ts.into_inner();
    let commit_client = suite.get_tikv_client(region_id).clone();

    fail::cfg("before_cdc_flush_apply", "pause").unwrap();
    let resolved_sink_sequence = std::thread::scope(|scope| {
        let commit_task = scope.spawn(move || commit_client.kv_commit(&commit_request));
        let resolved_sink_sequence = drain_until(&mut events, |event| {
            event.sequence > lost_terminal_sequence
                && matches!(event.payload, CdcEventPayload::Sink {
                    kind: SinkKind::Resolved,
                    request_id: event_request,
                    region_id: event_region,
                    min_ts,
                    max_ts,
                    result: SinkResult::Accepted,
                    ..
                } if event_request == request_id
                    && event_region == region_id
                    && min_ts > commit_ts.into_inner()
                    && max_ts == min_ts)
        });
        fail::remove("before_cdc_flush_apply");
        let commit_response = commit_task.join().unwrap().unwrap();
        assert!(!commit_response.has_region_error(), "{commit_response:?}");
        assert!(!commit_response.has_error(), "{commit_response:?}");
        resolved_sink_sequence
            .unwrap_or_else(|| panic!("missing resolved sink above commit-ts in {events:#?}"))
    });

    let committed_sink_sequence = drain_until(&mut events, |event| {
        event.sequence > resolved_sink_sequence
            && matches!(event.payload, CdcEventPayload::Sink {
                kind: SinkKind::Committed,
                request_id: event_request,
                region_id: event_region,
                min_ts,
                max_ts,
                result: SinkResult::Accepted,
                ..
            } if event_request == request_id
                && event_region == region_id
                && min_ts == commit_ts.into_inner()
                && max_ts == commit_ts.into_inner())
    })
    .unwrap_or_else(|| panic!("missing committed sink after resolved sink in {events:#?}"));

    suite.stop();
    events.extend(cdc_trace::drain_sorted());
    assert!(
        events
            .windows(2)
            .all(|pair| pair[0].sequence < pair[1].sequence)
    );
    assert!(committed_sink_sequence > resolved_sink_sequence);

    let lost_terminal = events.iter().find(|event| {
        matches!(event.payload, CdcEventPayload::MultiBatch {
            task_sequence,
            stage: MultiBatchStage::DiscardedStaleCdcId,
            region_id: event_region,
            batch_cdc_id,
            current_cdc_id,
            ..
        } if task_sequence == lost_task_sequence
            && event_region == region_id
            && batch_cdc_id != current_cdc_id)
    });
    assert!(
        lost_terminal.is_some(),
        "missing explicit lost-prewrite terminal"
    );
    assert!(!events.iter().any(|event| {
        matches!(event.payload, CdcEventPayload::DelegateLock {
            action: DelegateLockAction::EffectiveInsert,
            region_id: event_region,
            key: event_key,
            start_ts: event_start_ts,
            ..
        } if event_region == region_id
            && event_key == key_identity
            && event_start_ts == start_ts.into_inner())
    }));
    assert!(events.iter().any(|event| {
        matches!(event.payload, CdcEventPayload::TxnCommand {
            region_id: event_region,
            kind: TxnCommandKind::Prewrite,
            key: Some(event_key),
            start_ts: event_start_ts,
            ..
        } if event_region == region_id
            && event_key == key_identity
            && event_start_ts == start_ts.into_inner())
    }));
    assert!(events.iter().any(|event| {
        matches!(event.payload, CdcEventPayload::TxnCommand {
            region_id: event_region,
            kind: TxnCommandKind::Commit,
            key: Some(event_key),
            start_ts: event_start_ts,
            commit_ts: Some(event_commit_ts),
            ..
        } if event_region == region_id
            && event_key == key_identity
            && event_start_ts == start_ts.into_inner()
            && event_commit_ts == commit_ts.into_inner())
    }));
    assert!(events.iter().any(|event| {
        matches!(event.payload, CdcEventPayload::CmLock {
            action: CmLockAction::Inserted,
            key: event_key,
            new_start_ts: Some(event_start_ts),
            ..
        } if event_key == key_identity && event_start_ts == start_ts.into_inner())
    }));
    assert!(events.iter().any(|event| {
        matches!(event.payload, CdcEventPayload::CmLock {
            action: CmLockAction::RemovedByGuardDrop | CmLockAction::RemovedByClosure,
            key: event_key,
            prior_start_ts: Some(event_start_ts),
            ..
        } if event_key == key_identity && event_start_ts == start_ts.into_inner())
    }));
    let apply_commit = events.iter().find(|event| {
        matches!(event.payload, CdcEventPayload::ApplyCommand {
            region_id: event_region,
            index,
            term,
            row_kind: ApplyRowKind::Commit,
            key: event_key,
            start_ts: event_start_ts,
            commit_ts: Some(event_commit_ts),
            ..
        } if event_region == region_id
            && index > 0
            && term > 0
            && event_key == key_identity
            && event_start_ts == start_ts.into_inner()
            && event_commit_ts == commit_ts.into_inner())
    });
    assert!(apply_commit.is_some(), "missing indexed applied commit");

    let evidence: Vec<_> = events
        .iter()
        .filter(|event| {
            event.sequence == lost_terminal_sequence
                || event.sequence == resolved_sink_sequence
                || event.sequence == committed_sink_sequence
                || matches!(event.payload, CdcEventPayload::TxnCommand { start_ts: event_start_ts, .. } if event_start_ts == start_ts.into_inner())
                || matches!(event.payload, CdcEventPayload::CmLock { prior_start_ts: Some(event_start_ts), .. } | CdcEventPayload::CmLock { new_start_ts: Some(event_start_ts), .. } if event_start_ts == start_ts.into_inner())
                || matches!(event.payload, CdcEventPayload::ApplyCommand { row_kind: ApplyRowKind::Commit, start_ts: event_start_ts, .. } if event_start_ts == start_ts.into_inner())
        })
        .collect();
    println!("typed resolved-before-committed evidence: {evidence:#?}");
    cdc_trace::set_cdc_trace_recorder(0);
}
