// Copyright 2026 PingCAP, Inc.

use super::*;

fn new_ledger() -> Arc<FlushObligationLedger> {
    let ledger = FlushObligationLedger::new();
    ledger.replace_shard_from_recovery(7, 3, 11, true, []);
    ledger
}

fn claim(ledger: &Arc<FlushObligationLedger>) -> InitialFlushObligation {
    ledger
        .claim_initial(7, 3, 11, 100, 10, vec![106, 109], vec![103, 106, 109])
        .unwrap()
}

fn change() -> ChangeSet {
    let mut change = ChangeSet::new();
    change.set_shard_id(7);
    change.set_shard_ver(3);
    change.mut_initial_flush().set_base_version(100);
    change.mut_initial_flush().set_data_sequence(10);
    change
}

fn debt() -> InitialFlushDebt {
    InitialFlushDebt {
        change_set_bytes: 4096,
        l0_files: 3,
    }
}

fn known(ledger: &FlushObligationLedger, incarnation: u64) -> InitialFlushKnownObligations {
    let InitialFlushObligationEvidence::Known(known) = ledger.initial_evidence(7, 3, incarnation)
    else {
        panic!("expected a complete captured-task quote");
    };
    known
}

#[test]
fn test_initial_flush_obligation_follows_result_proposal_and_apply() {
    let ledger = new_ledger();
    assert_eq!(
        ledger.initial_evidence(7, 3, 11),
        InitialFlushObligationEvidence::Unknown(InitialFlushUnknownReason::TaskNotCaptured)
    );
    let token = claim(&ledger);
    assert!(
        ledger
            .claim_initial(7, 3, 11, 100, 10, vec![106, 109], vec![103, 106, 109],)
            .is_none()
    );
    assert_eq!(
        ledger.initial_evidence(7, 3, 11),
        InitialFlushObligationEvidence::Unknown(InitialFlushUnknownReason::UnquotedTask)
    );

    token.worker_started();
    token.quote(Some(debt()));
    let running = known(&ledger, 11);
    let task = running.task.unwrap();
    assert_eq!(task.phase, InitialFlushPhase::Running);
    assert_eq!(task.memtable_versions, vec![106, 109]);
    assert_eq!(task.consumed_memtable_versions, vec![103, 106, 109]);
    assert_eq!(task.debt, debt());
    // An initial-task quote does not make normal or writable debt complete.
    assert_eq!(
        ledger.evidence(7, 3, 11),
        NormalFlushObligationEvidence::Unknown(NormalFlushUnknownReason::InitialFlushIncomplete)
    );

    let change = change();
    token.result_ready(&change);
    assert_eq!(
        known(&ledger, 11).task.unwrap().phase,
        InitialFlushPhase::ResultReady
    );
    let envelope = EngineMetaChange::flush(change, FlushObligation::initial(token));
    assert_eq!(
        known(&ledger, 11).task.unwrap().phase,
        InitialFlushPhase::Routed
    );
    let (_, token) = envelope.into_parts();
    let token = token.unwrap();
    token.proposed(5, 42);
    token.committed(5, 42);
    let committed = known(&ledger, 11);
    assert!(committed.revision > running.revision);
    assert_eq!(
        committed.task.unwrap().phase,
        InitialFlushPhase::Committed { term: 5, index: 42 }
    );

    // Losing a committed callback cannot release debt before published apply.
    drop(token);
    assert!(known(&ledger, 11).task.is_some());
    ledger.replace_shard(7, 3, 11, false, []);
    assert!(known(&ledger, 11).task.is_none());
}

#[test]
fn test_initial_flush_rejection_fences_obsolete_worker_callbacks() {
    let ledger = new_ledger();
    let token = claim(&ledger);
    let old_key = token.key;
    let old_claim = token.claim_id;
    token.worker_started();
    token.quote(Some(debt()));
    token.result_ready(&change());
    let envelope = EngineMetaChange::flush(change(), FlushObligation::initial(token));
    let (_, token) = envelope.into_parts();
    let token = token.unwrap();
    token.proposed(5, 42);
    token.retry();
    assert_eq!(
        ledger.initial_evidence(7, 3, 11),
        InitialFlushObligationEvidence::Unknown(InitialFlushUnknownReason::TaskNotCaptured)
    );

    let replacement = claim(&ledger);
    replacement.worker_started();
    replacement.quote(Some(debt()));
    let expected = known(&ledger, 11);
    assert_ne!(expected.task.as_ref().unwrap().capture_id, old_claim);
    ledger.update_initial(old_key, old_claim, |task| task.terminal_unknown = true);
    ledger.rearm_initial(old_key, old_claim, true);
    assert_eq!(known(&ledger, 11), expected);
}

#[test]
fn test_initial_flush_conflicting_or_oversized_results_remain_unknown() {
    let ledger = new_ledger();
    let token = claim(&ledger);
    token.worker_started();
    token.quote(Some(debt()));
    token.quote(Some(InitialFlushDebt {
        change_set_bytes: 512,
        l0_files: 1,
    }));
    token.quote(Some(debt()));
    assert_eq!(
        ledger.initial_evidence(7, 3, 11),
        InitialFlushObligationEvidence::Unknown(InitialFlushUnknownReason::UnquotedTask)
    );
    token.retry();

    let token = claim(&ledger);
    token.worker_started();
    token.quote(Some(debt()));
    let mut oversized = change();
    oversized
        .mut_initial_flush()
        .set_outer_end(vec![0xaa; 4096]);
    token.result_ready(&oversized);
    token.result_ready(&change());
    assert_eq!(
        ledger.initial_evidence(7, 3, 11),
        InitialFlushObligationEvidence::Unknown(InitialFlushUnknownReason::UnquotedTask)
    );
}

#[test]
fn test_initial_flush_claim_is_rebuilt_after_restart_and_replacement() {
    let ledger = new_ledger();
    let stale = claim(&ledger);
    stale.worker_started();
    stale.quote(Some(debt()));
    stale.result_ready(&change());
    stale.routed();
    stale.proposed(5, 42);

    // Recovery creates a new local ledger from the still-incomplete shard;
    // neither a quote nor an accepted proposal is inferred from the old task.
    let recovered = new_ledger();
    assert_eq!(
        recovered.initial_evidence(7, 3, 11),
        InitialFlushObligationEvidence::Unknown(InitialFlushUnknownReason::TaskNotCaptured)
    );
    let _fresh = claim(&recovered);

    ledger.replace_shard(7, 3, 12, true, []);
    let current = ledger
        .claim_initial(7, 3, 12, 100, 10, vec![106, 109], vec![103, 106, 109])
        .unwrap();
    current.worker_started();
    current.quote(Some(debt()));
    let expected = known(&ledger, 12);
    stale.committed(5, 42);
    stale.retry();
    assert_eq!(known(&ledger, 12), expected);
    assert_eq!(
        ledger.initial_evidence(7, 3, 11),
        InitialFlushObligationEvidence::Unknown(InitialFlushUnknownReason::LedgerIdentityChanged)
    );
}

#[test]
fn test_initial_flush_result_cannot_exceed_quoted_l0_count() {
    let ledger = new_ledger();
    let token = claim(&ledger);
    token.worker_started();
    token.quote(Some(debt()));
    let mut result = change();
    for id in 1..=4 {
        let mut file = kvenginepb::L0Create::new();
        file.set_id(id);
        result.mut_initial_flush().mut_l0_creates().push(file);
    }
    assert!(debt().covers_result(result.write_to_bytes().unwrap().len() as u64));
    token.result_ready(&result);
    assert_eq!(
        ledger.initial_evidence(7, 3, 11),
        InitialFlushObligationEvidence::Unknown(InitialFlushUnknownReason::UnquotedTask)
    );
}
