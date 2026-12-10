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

//! Regression cases for fresh pressure feedback and parallel tenant exits.

use super::*;

fn sample(observed_at: Instant, usage: u64, rate: f64) -> Pressure {
    Pressure {
        usage,
        soft: 1000,
        hard: 2000,
        min_rate: 1.0,
        rate,
        observed_at,
        age: Duration::ZERO,
        process_pressure: false,
    }
}

fn policy_at(now: Instant) -> Policy {
    Policy::new(Duration::from_millis(20), 1 << 20, now)
}

#[test]
fn test_pending_age_follows_fifo_head_after_cancellation_and_grant() {
    let origin = Instant::now();
    let mut policy = policy_at(origin);
    let first = policy.enqueue(1, 100, origin).unwrap();
    let second = policy
        .enqueue(1, 200, origin + Duration::from_secs(2))
        .unwrap();
    let now = origin + Duration::from_secs(3);
    assert_eq!(
        policy
            .tenant_snapshot(1, now)
            .unwrap()
            .oldest_pending_age_seconds,
        3.0
    );
    assert!(policy.cancel_pending(first, now));
    assert_eq!(
        policy
            .tenant_snapshot(1, now)
            .unwrap()
            .oldest_pending_age_seconds,
        1.0
    );
    let grants = policy.tick(now, sample(now, 0, f64::INFINITY), true);
    assert_eq!(grants.len(), 1);
    assert_eq!(grants[0].id, second);
    let snapshot = policy.tenant_snapshot(1, now).unwrap();
    assert_eq!(snapshot.oldest_pending_age_seconds, 0.0);
    assert_eq!(snapshot.inflight_bytes, 200);
    for grant in grants {
        policy.complete(grant, now);
    }
    assert!(policy.drained());
}

fn record_grants(policy: &mut Policy, keyspace: u32, bytes: usize, now: Instant) {
    policy.record_offered(keyspace, bytes, now);
    policy.record_observed(keyspace, bytes, now);
}

fn growing_policy(origin: Instant) -> Policy {
    let mut policy = policy_at(origin);
    for (seconds, usage) in [(0, 1100), (1, 1200), (2, 1300)] {
        let now = origin + Duration::from_secs(seconds);
        record_grants(&mut policy, 1, 1000, now);
        record_grants(&mut policy, 2, 10, now);
        assert!(
            policy
                .tick(now, sample(now, usage, 10_000.0), true)
                .is_empty()
        );
    }
    policy
}

#[test]
fn test_two_fresh_growth_samples_limit_offender_before_emergency() {
    let origin = Instant::now();
    let policy = growing_policy(origin);
    let now = origin + Duration::from_secs(2);
    let state = policy.snapshot();
    let observed_grants = policy.granted_rate(policy.window_tick(now));

    assert_eq!(state.growth_cuts, 1);
    assert!(state.growth_rate_limit < observed_grants);
    assert!(state.total_rate < state.source_rate);
    assert!(!state.global_fallback);
    assert!(!state.emergency_active);
    assert!(policy.tenant_snapshot(1, now).unwrap().limited);
    assert!(!policy.tenant_snapshot(2, now).unwrap().limited);
    assert_eq!(state.bypass_rate, 10.0);
    assert_eq!(state.limited_rate, state.total_rate - state.bypass_rate);
}

#[test]
fn test_repeated_control_polls_do_not_reapply_one_pressure_sample() {
    let origin = Instant::now();
    let mut policy = growing_policy(origin);
    let observed_at = origin + Duration::from_secs(2);
    let original = policy.snapshot();

    for poll in 1..=9 {
        let age = Duration::from_millis(poll * 100);
        let pressure = Pressure {
            age,
            ..sample(observed_at, 1300, 10_000.0)
        };
        assert!(policy.tick(observed_at + age, pressure, true).is_empty());
        let current = policy.snapshot();
        assert_eq!(current.growth_cuts, original.growth_cuts);
        assert_eq!(current.growth_rate_limit, original.growth_rate_limit);
    }
}

#[test]
fn test_single_growth_spike_and_distant_headroom_do_not_cut_rate() {
    let origin = Instant::now();
    for usage in [[1100, 1200, 1200], [1100, 1120, 1140]] {
        let mut policy = policy_at(origin);
        for (seconds, usage) in usage.iter().copied().enumerate() {
            let now = origin + Duration::from_secs(seconds as u64);
            record_grants(&mut policy, 1, 1000, now);
            record_grants(&mut policy, 2, 10, now);
            policy.tick(now, sample(now, usage, 10_000.0), true);
            assert_eq!(policy.snapshot().growth_cuts, 0);
            assert!(policy.snapshot().growth_rate_limit.is_infinite());
            assert!(!policy.snapshot().global_fallback);
        }
    }
}

#[test]
fn test_healthy_growth_cap_recovery_keeps_existing_large_request_debt() {
    let origin = Instant::now();
    let mut policy = growing_policy(origin);
    let now = origin + Duration::from_secs(2);
    let initial_cap = policy.snapshot().growth_rate_limit;
    let existing_credit = policy.snapshot().balance;
    let request = policy.enqueue(1, 50_000, now).unwrap();
    let grant = policy
        .tick(now, sample(now, 1300, 10_000.0), true)
        .pop()
        .unwrap();
    assert_eq!(grant.id, request);
    assert!(grant.limited);
    assert_eq!(grant.charge, 50_000);
    policy.complete(grant, now);
    assert_eq!(policy.snapshot().balance, existing_credit - 50_000.0);

    // Fresh healthy observations eventually recover the cap. Each interval
    // still repays only the old rate; recovery must never forgive the debt.
    let mut previous_cap = initial_cap;
    for seconds in 3..=10 {
        let now = origin + Duration::from_secs(seconds);
        let before = policy.snapshot();
        assert!(
            policy
                .tick(now, sample(now, 500, f64::INFINITY), true)
                .is_empty()
        );
        let after = policy.snapshot();
        let expected_balance = before.balance + before.limited_rate;
        assert!((after.balance - expected_balance).abs() < 1e-8);
        assert!(after.balance < 0.0);
        assert!(after.total_rate.is_finite());
        if seconds >= 8 {
            assert!(after.growth_rate_limit > previous_cap);
        } else {
            assert_eq!(after.growth_rate_limit, initial_cap);
        }
        previous_cap = after.growth_rate_limit;
    }
    assert_eq!(policy.snapshot().growth_cuts, 1);
    assert_eq!(policy.snapshot().inflight_requests, 0);
}

#[test]
fn test_low_demand_tenants_exit_in_parallel_and_reserve_aggregate_bypass() {
    let origin = Instant::now();
    let mut policy = policy_at(origin);
    for (keyspace, bytes) in [(1, 1000), (2, 10), (3, 10), (4, 10)] {
        record_grants(&mut policy, keyspace, bytes, origin);
    }
    policy.tick(origin, sample(origin, 2000, 1000.0), true);
    assert_eq!(policy.snapshot().limited_keyspaces, 4);

    let now = origin + Duration::from_secs(11);
    for (keyspace, bytes) in [(1, 1000), (2, 10), (3, 10), (4, 10)] {
        record_grants(&mut policy, keyspace, bytes, now);
    }
    policy.tick(now, sample(now, 1200, 1000.0), true);
    assert!(!policy.snapshot().global_fallback);
    assert!(policy.tenant_snapshot(1, now).unwrap().limited);
    for keyspace in [2, 3, 4] {
        let tenant = policy.tenant_snapshot(keyspace, now).unwrap();
        assert!(!tenant.limited);
        assert_eq!(tenant.exit_state, "observing");
    }
    let state = policy.snapshot();
    assert_eq!(state.exit_trials, 3);
    assert_eq!(state.bypass_rate, 30.0);
    assert_eq!(state.limited_rate, 970.0);
    assert!(state.bypass_rate <= state.total_rate * 0.9);
}

#[test]
fn test_exit_does_not_overbook_existing_bypass_grants() {
    let origin = Instant::now();
    let mut policy = policy_at(origin);
    for (keyspace, bytes) in [(1, 1000), (2, 20), (9, 890)] {
        record_grants(&mut policy, keyspace, bytes, origin);
    }
    // Establish limited membership from an earlier pressure episode while
    // keyspace 9 remains an existing bypass consumer.
    policy.join(1, origin);
    policy.join(2, origin);
    policy.tick(origin, sample(origin, 1200, 1000.0), true);

    let now = origin + Duration::from_secs(11);
    for (keyspace, bytes) in [(1, 1000), (2, 20), (9, 890)] {
        record_grants(&mut policy, keyspace, bytes, now);
    }
    policy.tick(now, sample(now, 1200, 1000.0), true);
    assert!(policy.tenant_snapshot(2, now).unwrap().limited);
    assert_eq!(policy.tenant_snapshot(2, now).unwrap().exit_state, "budget");
    assert_eq!(policy.snapshot().bypass_rate, 890.0);
    assert_eq!(policy.snapshot().exit_trials, 0);

    let later = origin + Duration::from_secs(17);
    for (keyspace, bytes) in [(1, 1000), (2, 20), (9, 850)] {
        record_grants(&mut policy, keyspace, bytes, later);
    }
    policy.tick(later, sample(later, 1200, 1000.0), true);
    assert!(!policy.tenant_snapshot(2, later).unwrap().limited);
    assert_eq!(policy.snapshot().bypass_rate, 870.0);
    assert_eq!(policy.snapshot().limited_rate, 130.0);
}

fn queued_exit(origin: Instant) -> (Policy, Instant, [u64; 2]) {
    let mut policy = policy_at(origin);
    record_grants(&mut policy, 1, 1000, origin);
    record_grants(&mut policy, 2, 10, origin);
    policy.tick(origin, sample(origin, 2000, 1000.0), true);
    let now = origin + Duration::from_secs(11);
    record_grants(&mut policy, 1, 1000, now);
    let first = policy.enqueue(2, 30, now).unwrap();
    let second = policy.enqueue(2, 30, now).unwrap();
    (policy, now, [first, second])
}

#[test]
fn test_queued_exit_charges_old_fifo_before_bypass_and_settles_old_receipts() {
    let origin = Instant::now();
    let (mut policy, now, ids) = queued_exit(origin);
    let mut first_grants = policy.tick(now, sample(now, 1200, 1000.0), true);
    assert_eq!(first_grants.len(), 1);
    let first = first_grants.pop().unwrap();
    assert_eq!(first.id, ids[0]);
    assert!(first.limited);
    assert_eq!(first.charge, 30);
    let tenant = policy.tenant_snapshot(2, now).unwrap();
    assert!(tenant.limited);
    assert_eq!(tenant.pending_requests, 1);
    assert_eq!(tenant.exit_state, "draining");

    let later = now + Duration::from_millis(20);
    let mut second_grants = policy.tick(later, sample(now, 1200, 1000.0), true);
    assert_eq!(second_grants.len(), 1);
    let second = second_grants.pop().unwrap();
    assert_eq!(second.id, ids[1]);
    assert!(second.limited);
    assert_eq!(second.charge, 30);
    let tenant = policy.tenant_snapshot(2, later).unwrap();
    assert!(!tenant.limited);
    assert_eq!(tenant.pending_requests, 0);
    assert_eq!(tenant.inflight_requests, 2);
    assert_eq!(tenant.inflight_bytes, 60);
    assert_eq!(tenant.exit_state, "observing");
    assert!(policy.snapshot().balance < 0.0);

    // New work may bypass, but both outstanding old receipts still own their
    // original full charges, even after the membership change.
    let balance = policy.snapshot().balance;
    let new_id = policy.enqueue(2, 1, later).unwrap();
    let new = policy
        .tick(later, sample(now, 1200, 1000.0), true)
        .pop()
        .unwrap();
    assert_eq!(new.id, new_id);
    assert!(!new.limited);
    assert_eq!(new.charge, 0);
    assert_eq!(policy.snapshot().balance, balance);
    policy.complete(first, later);
    assert_eq!(policy.snapshot().balance, balance);
    assert_eq!(policy.snapshot().inflight_bytes, 31);
    let expected_refund = (balance + second.charge as f64).min(policy.capacity());
    policy.refund(second, later);
    assert!((policy.snapshot().balance - expected_refund).abs() < 1e-8);
    assert_eq!(policy.snapshot().inflight_bytes, 1);
    policy.refund(new, later);
    assert!((policy.snapshot().balance - expected_refund).abs() < 1e-8);
    assert_eq!(policy.snapshot().inflight_requests, 0);
    assert_eq!(policy.tenant_snapshot(2, later).unwrap().inflight_bytes, 0);
}

#[test]
fn test_cancelling_last_queued_request_finishes_draining_exit() {
    let origin = Instant::now();
    let (mut policy, now, ids) = queued_exit(origin);
    let first = policy
        .tick(now, sample(now, 1200, 1000.0), true)
        .pop()
        .unwrap();
    assert_eq!(first.id, ids[0]);
    assert_eq!(
        policy.tenant_snapshot(2, now).unwrap().exit_state,
        "draining"
    );
    let balance = policy.snapshot().balance;
    assert!(policy.cancel_pending(ids[1], now));
    assert_eq!(policy.snapshot().balance, balance);
    assert!(!policy.cancel_pending(ids[1], now));

    let later = now + CONTROL_INTERVAL;
    assert!(
        policy
            .tick(later, sample(later, 1200, 1000.0), true)
            .is_empty()
    );
    let tenant = policy.tenant_snapshot(2, later).unwrap();
    assert!(!tenant.limited);
    assert_eq!(tenant.exit_state, "observing");
    assert_eq!(tenant.inflight_requests, 1);
    policy.complete(first, later);
    assert_eq!(policy.snapshot().inflight_requests, 0);
}

fn stale_floor_sample(origin: Instant, seconds: u64, usage: u64) -> Pressure {
    Pressure {
        min_rate: 100.0,
        ..sample(origin + Duration::from_secs(seconds), usage, f64::INFINITY)
    }
}

fn policy_after_stale_cut(origin: Instant) -> Policy {
    let mut policy = policy_at(origin);
    let initial = stale_floor_sample(origin, 0, 970);
    policy.tick(origin, initial, true);
    let age = Duration::from_secs(7);
    policy.tick(origin + age, Pressure { age, ..initial }, true);
    assert_eq!(policy.snapshot().total_rate, initial.min_rate);
    assert!(policy.snapshot().global_fallback);
    policy
}

#[test]
fn test_stale_floor_recovers_at_97_percent_only_with_stable_samples_and_demand() {
    let origin = Instant::now();
    let mut policy = policy_after_stale_cut(origin);
    for seconds in 8..=12 {
        let p = stale_floor_sample(origin, seconds, 970);
        policy.record_offered(1, 105, p.observed_at);
        policy.tick(p.observed_at, p, true);
        assert_eq!(policy.snapshot().total_rate, 100.0);
    }

    // A control poll of the previous sample cannot finish the five-second window.
    let p = stale_floor_sample(origin, 12, 970);
    let age = Duration::from_secs(1);
    policy.tick(p.observed_at + age, Pressure { age, ..p }, true);
    assert_eq!(policy.snapshot().total_rate, 100.0);
    for (seconds, offered, expected) in [(14, 105, 105.0), (15, 1000, 105.0 * 1.1)] {
        let p = stale_floor_sample(origin, seconds, 970);
        policy.record_offered(1, offered, p.observed_at);
        policy.tick(p.observed_at, p, true);
        assert_eq!(policy.snapshot().total_rate, expected);
    }
    let p = stale_floor_sample(origin, 15, 970);
    let half = Duration::from_millis(500);
    let at = p.observed_at + half;
    policy.tick(
        at,
        Pressure {
            observed_at: at,
            ..p
        },
        true,
    );
    assert_eq!(policy.snapshot().total_rate, 105.0 * 1.1);

    // Once demand ages out the finite budget holds, even with fresh samples.
    for seconds in 21..=28 {
        let p = stale_floor_sample(origin, seconds, 970);
        policy.tick(p.observed_at, p, true);
        assert_eq!(policy.snapshot().total_rate, 105.0 * 1.1);
    }
    for seconds in 29..=34 {
        let p = stale_floor_sample(origin, seconds, 950);
        policy.tick(p.observed_at, p, true);
        assert_eq!(policy.snapshot().total_rate.is_infinite(), seconds == 34);
    }
}

#[test]
fn test_stale_floor_probe_stops_on_growth_near_97_percent_and_requalifies() {
    let origin = Instant::now();
    let mut policy = policy_after_stale_cut(origin);
    let first_step = 100.0 * RECOVERY_RATE_FACTOR;
    for seconds in 8..=24 {
        let usage = 970 + seconds.clamp(13, 19) - 13;
        let p = stale_floor_sample(origin, seconds, usage);
        policy.record_offered(1, 1000, p.observed_at);
        policy.tick(p.observed_at, p, true);
        let expected = match seconds {
            8..=12 => 100.0,
            13..=23 => first_step,
            _ => first_step * RECOVERY_RATE_FACTOR,
        };
        assert_eq!(policy.snapshot().total_rate, expected, "second {seconds}");
    }
}

#[test]
fn test_near_soft_probe_requires_a_stale_cut_and_uninterrupted_samples() {
    let origin = Instant::now();
    let mut stale = policy_after_stale_cut(origin);
    let mut finite = policy_at(origin);
    let p = stale_floor_sample(origin, 0, 1000);
    finite.tick(origin, Pressure { rate: 100.0, ..p }, true);
    for seconds in [8, 9, 10, 11, 15, 16, 17, 18, 19, 20] {
        let p = stale_floor_sample(origin, seconds, 970);
        for policy in [&mut stale, &mut finite] {
            policy.record_offered(1, 1000, p.observed_at);
            policy.tick(p.observed_at, p, true);
        }
        assert_eq!(finite.snapshot().total_rate, 100.0);
        assert_eq!(
            stale.snapshot().total_rate,
            if seconds == 20 { 100.0 * 1.1 } else { 100.0 }
        );
    }
}

#[test]
fn test_stale_budget_expires_from_the_last_fresh_observation() {
    let origin = Instant::now();
    for rate in [f64::INFINITY, 400.0] {
        let mut policy = policy_at(origin);
        let observed = sample(origin, 500, rate);
        // The first control poll already sees a two-second-old sample.
        policy.tick(
            origin + Duration::from_secs(2),
            Pressure {
                age: Duration::from_secs(2),
                ..observed
            },
            true,
        );
        for seconds in [4, 5, 6, 7] {
            let age = Duration::from_secs(seconds);
            let now = origin + age;
            policy.enqueue(1, 1000, now).unwrap();
            let grants = policy.tick(now, Pressure { age, ..observed }, true);
            let snapshot = policy.snapshot();
            assert_eq!(snapshot.reason, "stale");
            if seconds <= 6 {
                assert_eq!(snapshot.total_rate, rate);
                assert!(!snapshot.global_fallback);
                if rate.is_infinite() {
                    assert_eq!(grants.len(), 1);
                    assert!(!grants[0].limited);
                }
            } else {
                assert_eq!(snapshot.total_rate, observed.min_rate);
                assert!(snapshot.global_fallback);
                assert!(policy.tenant_snapshot(1, now).unwrap().limited);
            }
            for grant in grants {
                policy.complete(grant, now);
            }
        }
    }
}

#[test]
fn test_fresh_sample_ends_stale_grace_immediately() {
    let origin = Instant::now();
    let mut policy = policy_at(origin);
    let observed = sample(origin, 500, f64::INFINITY);
    policy.tick(origin, observed, true);
    let age = Duration::from_secs(4);
    policy.tick(origin + age, Pressure { age, ..observed }, true);
    let now = origin + Duration::from_secs(5);
    policy.tick(now, sample(now, 2000, 250.0), true);
    assert_eq!(policy.snapshot().total_rate, 250.0);
    assert_eq!(policy.snapshot().reason, "hard_limit");
    assert!(policy.snapshot().global_fallback);

    // The grace period cannot clear an existing emergency without fresh input.
    let age = Duration::from_secs(6);
    policy.tick(
        now + age,
        Pressure {
            age,
            ..sample(now, 2000, 250.0)
        },
        true,
    );
    assert_eq!(policy.snapshot().total_rate, 250.0);
    assert!(policy.snapshot().global_fallback);
}

#[test]
fn test_metadata_capacity_rejects_new_keyspace_and_preserves_memory_budget() {
    let origin = Instant::now();
    let mut policy = policy_at(origin);
    let new_keyspace = MAX_KEYSPACES as u32;
    for keyspace in 0..new_keyspace {
        policy.record_offered(keyspace, 1, origin);
    }
    assert_eq!(
        policy.enqueue(new_keyspace, 1, origin),
        Err(QueueFull::Keyspaces)
    );
    policy.enqueue(0, 1000, origin).unwrap();
    let grants = policy.tick(origin, sample(origin, 900, f64::INFINITY), true);
    assert_eq!(grants.len(), 1);
    assert!(!grants[0].limited);
    policy.complete(grants.into_iter().next().unwrap(), origin);
    assert_eq!(policy.snapshot().reason, "metadata_capacity");
    assert!(policy.snapshot().total_rate.is_infinite());
    assert!(!policy.snapshot().global_fallback);

    // Both the live curve and an already learned growth cap keep their effect.
    policy.growth_rate_limit = 400.0;
    for (seconds, curve, expected) in [(1, 800.0, 400.0), (2, 300.0, 300.0)] {
        let now = origin + Duration::from_secs(seconds);
        assert_eq!(
            policy.enqueue(new_keyspace, 1, now),
            Err(QueueFull::Keyspaces)
        );
        policy.tick(now, sample(now, 1100, curve), true);
        assert_eq!(policy.snapshot().total_rate, expected);
        assert!(!policy.snapshot().global_fallback);
    }
    assert_eq!(policy.tenants.len(), MAX_KEYSPACES);

    // A real memory emergency takes precedence even while the table is full.
    let now = origin + Duration::from_secs(3);
    policy.tick(now, sample(now, 2000, 100.0), true);
    assert_eq!(policy.snapshot().reason, "hard_limit");
    assert!(policy.snapshot().global_fallback);
    assert_eq!(policy.snapshot().total_rate, 100.0);
}

#[test]
fn test_shared_debt_reclaims_idle_keyspaces_and_preserves_live_state() {
    const BORROWER: u32 = 0;
    const QUEUED: u32 = 1;
    const INFLIGHT: u32 = 2;
    const NEW: u32 = MAX_KEYSPACES as u32;
    const LOAN: usize = 12 << 20;
    const RATE: f64 = (128 << 10) as f64;

    let origin = Instant::now();
    let mut policy = policy_at(origin);
    for keyspace in 0..NEW {
        policy.record_offered(keyspace, 1, origin);
    }

    // Keep a bypass receipt alive across the switch to all-tenant throttling.
    policy.enqueue(INFLIGHT, 1, origin).unwrap();
    let receipt = policy
        .tick(origin, sample(origin, 900, f64::INFINITY), true)
        .pop()
        .unwrap();
    policy.tick(origin, sample(origin, 2000, RATE), true);
    policy.record_offered(BORROWER, LOAN, origin);
    let grant = policy
        .try_grant_oversized(BORROWER, LOAN, origin, false)
        .unwrap();
    policy.complete(grant, origin);
    policy.enqueue(QUEUED, 100, origin).unwrap();
    assert_eq!(policy.enqueue(NEW, 100, origin), Err(QueueFull::Keyspaces));

    // One loan outlasts the idle TTL. Only its elapsed repayment reduces debt.
    let now = origin + IDLE_RETENTION;
    assert!(policy.tick(now, sample(now, 2000, RATE), true).is_empty());
    assert_eq!(
        policy.balance,
        -(LOAN as f64) + RATE * IDLE_RETENTION.as_secs_f64()
    );
    assert!(policy.balance < 0.0);
    assert_eq!(policy.tenants.len(), 3);
    assert_eq!(policy.tenants[&BORROWER].virtual_bytes, LOAN as u128);
    assert_eq!(policy.tenants[&QUEUED].queue.len(), 1);
    assert_eq!(policy.tenants[&INFLIGHT].inflight, 1);
    policy.complete(receipt, now);

    // The new keyspace can queue immediately, and receives tokens after repayment.
    let new_request = policy.enqueue(NEW, 100, now).unwrap();
    assert!(policy.tick(now, sample(now, 2000, RATE), true).is_empty());
    let repaid = origin + Duration::from_secs(97);
    let grants = policy.tick(repaid, sample(repaid, 2000, RATE), true);
    assert!(grants.iter().any(|grant| grant.id == new_request));
    assert!(!policy.tenants.contains_key(&BORROWER));
    for grant in grants {
        policy.complete(grant, repaid);
    }
    assert!(policy.drained());
}

#[test]
fn test_hard_and_stale_pressure_still_protect_all_tenants() {
    let origin = Instant::now();
    for stale in [false, true] {
        let mut policy = policy_at(origin);
        let now = if stale {
            origin + Duration::from_secs(4)
        } else {
            origin
        };
        record_grants(&mut policy, 1, 1000, now);
        record_grants(&mut policy, 2, 1, now);
        let pressure = if stale {
            Pressure {
                age: Duration::from_secs(4),
                ..sample(origin, 500, f64::INFINITY)
            }
        } else {
            sample(origin, 2000, 1000.0)
        };
        policy.tick(now, pressure, true);
        let snapshot = policy.snapshot();
        assert!(snapshot.global_fallback);
        assert!(snapshot.emergency_active);
        assert_eq!(snapshot.reason, if stale { "stale" } else { "hard_limit" });
        assert_eq!(snapshot.limited_keyspaces, 2);
        for keyspace in [1, 2] {
            assert_eq!(
                policy.tenant_snapshot(keyspace, now).unwrap().exit_state,
                "fallback"
            );
        }
        record_grants(&mut policy, 3, 1, now);
        assert!(policy.tenant_snapshot(3, now).unwrap().limited);
        if stale {
            assert_eq!(snapshot.total_rate, pressure.min_rate);
        }
    }
}

#[test]
fn test_process_memory_emergency_does_not_train_growth_cap_from_minimum_rate() {
    let origin = Instant::now();
    for learned in [false, true] {
        let (mut policy, first_second, first_usage) = if learned {
            (growing_policy(origin), 3, 1400)
        } else {
            let mut policy = policy_at(origin);
            record_grants(&mut policy, 1, 1000, origin);
            policy.tick(origin, sample(origin, 1100, 10_000.0), true);
            (policy, 1, 1200)
        };
        let before = policy.snapshot();

        // RSS pressure can force the legacy source rate to its emergency
        // minimum even while ordinary memtable growth remains below hard.
        for offset in 0..2 {
            let now = origin + Duration::from_secs(first_second + offset);
            let pressure = Pressure {
                process_pressure: true,
                ..sample(now, first_usage + offset * 100, 1.0)
            };
            policy.tick(now, pressure, true);
            let after = policy.snapshot();
            assert!(after.global_fallback);
            assert_eq!(after.reason, "process_memory");
            assert_eq!(after.total_rate, pressure.min_rate);
            assert_eq!(after.growth_cuts, before.growth_cuts);
            assert_eq!(after.growth_rate_limit, before.growth_rate_limit);
        }
    }
}

#[test]
fn test_idle_trial_accepts_small_new_demand_without_false_reentry() {
    let origin = Instant::now();
    let mut policy = policy_at(origin);
    record_grants(&mut policy, 1, 1000, origin);
    record_grants(&mut policy, 2, 0, origin);
    policy.tick(origin, sample(origin, 2000, 1000.0), true);

    let now = origin + Duration::from_secs(11);
    record_grants(&mut policy, 1, 1000, now);
    policy.tick(now, sample(now, 1200, 1000.0), true);
    assert_eq!(policy.trials[&2].demand_floor, 0.0);
    assert!(!policy.tenant_snapshot(2, now).unwrap().limited);

    let later = now + CONTROL_INTERVAL;
    record_grants(&mut policy, 2, 10, later);
    policy.tick(later, sample(later, 1200, 1000.0), true);
    assert_eq!(policy.snapshot().trial_failures, 0);
    assert_eq!(
        policy.tenant_snapshot(2, later).unwrap().exit_state,
        "observing"
    );
    assert!(!policy.tenant_snapshot(2, later).unwrap().limited);
    assert_eq!(policy.snapshot().bypass_rate, 10.0);

    let id = policy.enqueue(2, 1, later).unwrap();
    let grant = policy
        .tick(later, sample(later, 1200, 1000.0), true)
        .pop()
        .unwrap();
    assert_eq!(grant.id, id);
    assert!(!grant.limited);
    assert_eq!(grant.charge, 0);
    policy.complete(grant, later);
}

#[test]
fn test_ordinary_bypass_offender_growth_does_not_revoke_small_tenant_trial() {
    let origin = Instant::now();
    let mut policy = policy_at(origin);
    for (keyspace, bytes) in [(1, 1000), (2, 10), (3, 20)] {
        record_grants(&mut policy, keyspace, bytes, origin);
    }
    policy.join(1, origin);
    policy.join(2, origin);
    policy.tick(origin, sample(origin, 1200, 1000.0), true);

    let now = origin + Duration::from_secs(11);
    for (keyspace, bytes) in [(1, 1000), (2, 10), (3, 20)] {
        record_grants(&mut policy, keyspace, bytes, now);
    }
    policy.tick(now, sample(now, 1200, 1000.0), true);
    assert_eq!(
        policy.tenant_snapshot(2, now).unwrap().exit_state,
        "observing"
    );
    assert!(!policy.trials.contains_key(&3));
    assert!(!policy.tenant_snapshot(3, now).unwrap().limited);

    // The established bypass writer, rather than the tiny observing tenant,
    // now pushes aggregate bypass grants above the Store's budget.
    let later = now + CONTROL_INTERVAL;
    record_grants(&mut policy, 3, 1000, later);
    policy.tick(later, sample(later, 1200, 1000.0), true);
    assert!(policy.tenant_snapshot(3, later).unwrap().limited);
    assert!(!policy.tenant_snapshot(2, later).unwrap().limited);
    assert_eq!(
        policy.tenant_snapshot(2, later).unwrap().exit_state,
        "observing"
    );
    assert_eq!(policy.snapshot().trial_failures, 0);
    assert_eq!(policy.snapshot().bypass_rate, 10.0);
}

#[test]
fn test_budget_shrink_revokes_largest_trial_without_revoking_tiny_trial() {
    let origin = Instant::now();
    let mut policy = policy_at(origin);
    for (keyspace, bytes) in [(1, 1000), (2, 10), (3, 100)] {
        record_grants(&mut policy, keyspace, bytes, origin);
        policy.join(keyspace, origin);
    }
    policy.tick(origin, sample(origin, 1200, 1000.0), true);

    let now = origin + Duration::from_secs(11);
    for (keyspace, bytes) in [(1, 1000), (2, 10), (3, 100)] {
        record_grants(&mut policy, keyspace, bytes, now);
    }
    policy.tick(now, sample(now, 1200, 1000.0), true);
    assert_eq!(policy.snapshot().exit_trials, 2);
    assert_eq!(policy.snapshot().bypass_rate, 110.0);

    let later = now + CONTROL_INTERVAL;
    policy.tick(later, sample(later, 1200, 100.0), true);
    assert!(policy.tenant_snapshot(3, later).unwrap().limited);
    assert!(!policy.tenant_snapshot(2, later).unwrap().limited);
    assert_eq!(
        policy.tenant_snapshot(2, later).unwrap().exit_state,
        "observing"
    );
    assert_eq!(policy.snapshot().exit_trials, 1);
    assert_eq!(policy.snapshot().trial_failures, 1);
    assert_eq!(policy.snapshot().bypass_rate, 10.0);
    assert_eq!(policy.snapshot().limited_rate, 90.0);
}

#[derive(Default)]
struct TrafficLedger {
    pending: BTreeMap<u64, (u32, usize, bool)>,
    completed: BTreeMap<u32, (usize, usize)>,
    victim_bypassed_while_debt_remained: bool,
}

impl TrafficLedger {
    fn drive(&mut self, policy: &mut Policy, now: Instant, pressure: Pressure) {
        for grant in policy.tick(now, pressure, true) {
            let expected = self.pending.remove(&grant.id).expect("grant issued once");
            assert_eq!((grant.keyspace, grant.bytes, grant.limited), expected);
            assert_eq!(grant.charge, if grant.limited { grant.bytes } else { 0 });
            self.victim_bypassed_while_debt_remained |=
                grant.keyspace == 2 && !grant.limited && policy.snapshot().balance < 0.0;
            let completed = self.completed.entry(grant.keyspace).or_default();
            completed.0 += 1;
            completed.1 += grant.bytes;
            policy.complete(grant, now);
        }
        assert_eq!(policy.snapshot().inflight_requests, 0);
    }

    fn offer(
        &mut self,
        policy: &mut Policy,
        keyspace: u32,
        bytes: usize,
        now: Instant,
        pressure: Pressure,
    ) {
        // Match acquire: drive first, enqueue, then drive with the same Instant.
        self.drive(policy, now, pressure);
        let limited = policy.tenant_snapshot(keyspace, now).unwrap().limited;
        let id = policy.enqueue(keyspace, bytes, now).unwrap();
        assert!(
            self.pending
                .insert(id, (keyspace, bytes, limited))
                .is_none()
        );
        self.drive(policy, now, pressure);
    }
}

#[test]
fn test_continuous_large_writer_does_not_keep_small_writer_limited_after_residency() {
    const MIB: usize = 1 << 20;
    let origin = Instant::now();
    let mut policy = Policy::new(Duration::from_millis(20), 2 << 30, origin);
    policy.record_offered(1, 0, origin);
    policy.record_offered(2, 0, origin);
    let base = Pressure {
        usage: 6_764_573_491,
        soft: 5_153_960_755,
        hard: 6_871_947_673,
        min_rate: MIB as f64,
        rate: (100 * MIB) as f64,
        observed_at: origin,
        age: Duration::ZERO,
        process_pressure: false,
    };
    let mut ledger = TrafficLedger::default();
    ledger.drive(
        &mut policy,
        origin,
        Pressure {
            usage: base.hard,
            ..base
        },
    );
    let mut first_exit = None;
    for ms in 1..=15_000 {
        let now = origin + Duration::from_millis(ms);
        let pressure = Pressure {
            usage: if ms < 1000 { base.hard } else { base.usage },
            observed_at: origin + Duration::from_secs(ms / 1000),
            age: Duration::from_millis(ms % 1000),
            ..base
        };
        if ms * 30 / 1000 > (ms - 1) * 30 / 1000 {
            ledger.offer(&mut policy, 1, 3 * MIB, now, pressure);
        }
        if ms * 300 / 1000 > (ms - 1) * 300 / 1000 {
            ledger.offer(&mut policy, 2, 1024, now, pressure);
        }
        ledger.drive(&mut policy, now, pressure);
        assert!(policy.tenant_snapshot(1, now).unwrap().limited);
        if !policy.tenant_snapshot(2, now).unwrap().limited {
            first_exit.get_or_insert(ms);
        }
    }
    assert!(first_exit.expect("victim exits under continuous traffic") <= 11_000);
    assert!(ledger.victim_bypassed_while_debt_remained);

    // Settle only the final finite set of requests; no new arrivals are added.
    let end = origin + Duration::from_millis(15_100);
    ledger.drive(
        &mut policy,
        end,
        Pressure {
            observed_at: origin + Duration::from_secs(15),
            age: Duration::from_millis(100),
            ..base
        },
    );
    assert!(ledger.pending.is_empty());
    assert_eq!(ledger.completed[&1], (450, 450 * 3 * MIB));
    assert_eq!(ledger.completed[&2], (4500, 4500 * 1024));
    assert_eq!(policy.snapshot().pending_requests, 0);
}

#[test]
fn test_healthy_cap_requires_sustained_low_demand_not_brief_empty_queue() {
    let origin = Instant::now();
    let mut policy = growing_policy(origin);
    for seconds in 3..=18 {
        let now = origin + Duration::from_secs(seconds);
        let pressure = sample(now, 500, f64::INFINITY);
        assert!(policy.tick(now, pressure, true).is_empty());
        assert!(policy.snapshot().growth_rate_limit.is_finite());
        let bytes = (policy.snapshot().total_rate * 0.8).ceil() as usize;
        let id = policy.enqueue(1, bytes, now).unwrap();
        let grant = policy.tick(now, pressure, true).pop().unwrap();
        assert_eq!(grant.id, id);
        assert!(grant.limited);
        policy.complete(grant, now);
        assert!(
            !policy.has_pending(),
            "queue is briefly empty after a real grant"
        );
        let later = now + Duration::from_millis(900);
        assert!(
            policy
                .tick(
                    later,
                    Pressure {
                        age: Duration::from_millis(900),
                        ..pressure
                    },
                    true
                )
                .is_empty()
        );
        assert!(policy.snapshot().growth_rate_limit.is_finite());
    }

    let mut quiet_start = None;
    let mut removed_at = None;
    for seconds in 19..=40 {
        let now = origin + Duration::from_secs(seconds);
        assert!(
            policy
                .tick(now, sample(now, 500, f64::INFINITY), true)
                .is_empty()
        );
        if let Some(since) = policy.growth_idle_since {
            quiet_start.get_or_insert(since);
        }
        if policy.snapshot().growth_rate_limit.is_infinite() {
            assert!(
                now.duration_since(quiet_start.expect("low-demand observation began"))
                    >= HEALTHY_WINDOW
            );
            removed_at = Some(now);
            break;
        }
        if let Some(since) = quiet_start {
            assert!(now.duration_since(since) < HEALTHY_WINDOW);
        }
    }
    assert!(
        removed_at.is_some(),
        "a genuinely idle healthy Store eventually removes the cap"
    );
}

#[test]
fn test_real_limited_wait_restarts_growth_cap_quiet_window() {
    let origin = Instant::now();
    let mut policy = growing_policy(origin);
    for seconds in 3..=9 {
        let now = origin + Duration::from_secs(seconds);
        policy.tick(now, sample(now, 500, f64::INFINITY), true);
    }
    let original_quiet_start = policy.growth_idle_since.unwrap();
    assert_eq!(original_quiet_start, origin + Duration::from_secs(8));

    // Membership is still inside its residency period. A small debt larger
    // than the 20ms burst blocks the next byte, without becoming high demand.
    let now = origin + Duration::from_millis(9100);
    let pressure = Pressure {
        age: Duration::from_millis(100),
        ..sample(origin + Duration::from_secs(9), 500, f64::INFINITY)
    };
    let bytes = (policy.snapshot().total_rate * 0.04).ceil() as usize;
    policy.enqueue(1, bytes, now).unwrap();
    let large = policy.tick(now, pressure, true).pop().unwrap();
    assert!(large.limited);
    assert!(policy.snapshot().balance < 0.0);
    let queued = policy.enqueue(1, 1, now).unwrap();
    assert!(policy.tick(now, pressure, true).is_empty());
    assert_eq!(policy.last_limited_wait, now);
    policy.complete(large, now);
    let later = now + CONTROL_INTERVAL;
    let small = policy
        .tick(
            later,
            Pressure {
                age: Duration::from_millis(200),
                ..pressure
            },
            true,
        )
        .pop()
        .unwrap();
    assert_eq!(small.id, queued);
    assert!(small.limited);
    policy.complete(small, later);
    assert!(!policy.has_pending());

    let reset_at = origin + Duration::from_secs(10);
    policy.tick(reset_at, sample(reset_at, 500, f64::INFINITY), true);
    assert_eq!(policy.growth_idle_since, Some(reset_at));
    for seconds in 11..=14 {
        let now = origin + Duration::from_secs(seconds);
        policy.tick(now, sample(now, 500, f64::INFINITY), true);
        assert!(policy.snapshot().growth_rate_limit.is_finite());
    }
    let end = origin + Duration::from_secs(15);
    policy.tick(end, sample(end, 500, f64::INFINITY), true);
    assert!(policy.snapshot().growth_rate_limit.is_infinite());
}
