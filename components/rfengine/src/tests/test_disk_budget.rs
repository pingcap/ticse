// Copyright 2026 PingCAP, Inc.

use std::sync::{Arc, Barrier};

use super::*;

fn charge(device: u64, bytes: u64) -> DeviceCharge {
    DeviceCharge { device, bytes }
}
fn budget() -> Arc<DiskBudget> {
    DiskBudget::new(&[
        DeviceLimit {
            device: 1,
            minimum_free: 100,
        },
        DeviceLimit {
            device: 2,
            minimum_free: 100,
        },
    ])
    .unwrap()
}
fn sample(budget: &DiskBudget, first: Option<u64>, second: Option<u64>) {
    let token = budget.begin_sample();
    assert!(budget.finish_sample(token, &[first, second]));
}

#[test]
fn test_multi_device_reservation_is_atomic_and_counts_duplicate_paths() {
    let budget = budget();
    assert!(matches!(
        budget.try_reserve(&[charge(1, 1)], 0),
        Err(BudgetError::UnknownSpace(1))
    ));
    sample(&budget, Some(1000), Some(200));
    assert!(matches!(
        budget.try_reserve(&[charge(1, 400), charge(2, 101)], 0),
        Err(BudgetError::Exhausted(2))
    ));
    assert_eq!(budget.available_bytes(1).unwrap(), 1000);
    let ticket = budget
        .try_reserve(&[charge(1, 300), charge(1, 200), charge(2, 100)], 0)
        .unwrap();
    assert_eq!(budget.available_bytes(1).unwrap(), 500);
    assert_eq!(budget.available_bytes(2).unwrap(), 100);
    drop(ticket);
    assert_eq!(budget.available_bytes(1).unwrap(), 1000);
    assert_eq!(budget.available_bytes(2).unwrap(), 200);
}

#[test]
fn test_sample_racing_queued_and_completed_io_never_refunds_writes() {
    let budget = budget();
    sample(&budget, Some(1000), Some(1000));
    let write = budget.try_reserve(&[charge(1, 200)], 0).unwrap().begin_io();
    let token = budget.begin_sample();
    write.complete(); // The write may have completed before statfs observed it.
    assert!(budget.finish_sample(token, &[Some(800), Some(1000)]));
    assert_eq!(budget.available_bytes(1).unwrap(), 600); // Conservative double charge.
    sample(&budget, Some(800), Some(1000));
    assert_eq!(budget.available_bytes(1).unwrap(), 800);
    let queued = budget.try_reserve(&[charge(1, 100)], 0).unwrap();
    sample(&budget, Some(800), Some(1000));
    assert_eq!(budget.available_bytes(1).unwrap(), 700);
    drop(queued);
    assert_eq!(budget.available_bytes(1).unwrap(), 800);
}

#[test]
fn test_stale_failed_and_foreign_samples_cannot_clear_pressure() {
    let budget = budget();
    sample(&budget, Some(200), Some(1000));
    let old = budget.begin_sample();
    let newest = budget.begin_sample();
    assert!(budget.finish_sample(newest, &[None, Some(1000)]));
    assert!(!budget.finish_sample(old, &[Some(10000), Some(10000)]));
    assert!(matches!(
        budget.available_bytes(1),
        Err(BudgetError::UnknownSpace(1))
    ));
    let restarted = super::DiskBudget::new(&[
        DeviceLimit {
            device: 1,
            minimum_free: 100,
        },
        DeviceLimit {
            device: 2,
            minimum_free: 100,
        },
    ])
    .unwrap();
    assert!(!restarted.finish_sample(budget.begin_sample(), &[Some(10000), Some(10000)]));
    assert!(matches!(
        restarted.available_bytes(1),
        Err(BudgetError::UnknownSpace(1))
    ));
}

#[test]
fn test_split_transfers_credit_and_uncertain_io_does_not_cancel_debt() {
    let budget = budget();
    sample(&budget, Some(1000), Some(1000));
    let mut owner = budget
        .try_reserve(&[charge(1, 500), charge(2, 400)], 0)
        .unwrap();
    owner.split(&[charge(1, 200), charge(2, 401)]).unwrap_err();
    assert_eq!(budget.available_bytes(1).unwrap(), 500);
    let io = owner
        .split(&[charge(1, 200), charge(2, 100)])
        .unwrap()
        .begin_io();
    drop(owner); // Cancels only unused drain-window bytes.
    assert_eq!(budget.available_bytes(1).unwrap(), 800);
    assert_eq!(budget.available_bytes(2).unwrap(), 900);
    let before_error = budget.begin_sample();
    drop(io); // Includes an uncertain/failed IO outcome: keep the full bound.
    assert!(matches!(
        budget.available_bytes(1),
        Err(BudgetError::UnknownSpace(1))
    ));
    assert!(matches!(
        budget.available_bytes(2),
        Err(BudgetError::UnknownSpace(2))
    ));
    assert!(!budget.finish_sample(before_error, &[Some(1000), Some(1000)]));
    sample(&budget, Some(850), Some(950));
    assert_eq!(budget.available_bytes(1).unwrap(), 850);
    assert_eq!(budget.available_bytes(2).unwrap(), 950);
}

#[test]
fn test_concurrent_regions_cannot_spend_the_same_device_capacity() {
    let budget = budget();
    sample(&budget, Some(1000), Some(1000));
    let barrier = Arc::new(Barrier::new(16));
    let mut threads = Vec::new();
    for _ in 0..16 {
        let budget = budget.clone();
        let barrier = barrier.clone();
        threads.push(std::thread::spawn(move || {
            barrier.wait();
            budget
                .try_reserve(&[charge(1, 200), charge(2, 200)], 100)
                .ok()
        }));
    }
    let tickets: Vec<_> = threads
        .into_iter()
        .filter_map(|thread| thread.join().unwrap())
        .collect();
    assert_eq!(tickets.len(), 4);
    assert_eq!(budget.available_bytes(1).unwrap(), 200);
    assert_eq!(budget.available_bytes(2).unwrap(), 200);
    drop(tickets);
    assert_eq!(budget.available_bytes(1).unwrap(), 1000);
}

#[test]
fn test_invalid_charge_and_floor_do_not_mutate_pending_bytes() {
    let budget = budget();
    sample(&budget, Some(u64::MAX), Some(1000));
    for charges in [vec![charge(99, 1)], vec![charge(1, u64::MAX), charge(1, 1)]] {
        budget.try_reserve(&charges, 0).unwrap_err();
        assert_eq!(budget.available_bytes(1).unwrap(), u64::MAX);
    }
    budget.try_reserve(&[charge(1, 1)], u64::MAX).unwrap_err();
    assert_eq!(budget.available_bytes(1).unwrap(), u64::MAX);
}

#[test]
fn test_maintenance_window_keeps_pending_escrow_across_rewrite_and_sampling() {
    let budget = budget();
    sample(&budget, Some(2000), Some(2000));
    let window = budget
        .reserve_maintenance_window(&[charge(1, 400), charge(2, 200)], 300)
        .unwrap();
    assert_eq!(budget.available_bytes(1).unwrap(), 1600);
    let mut lease = window.try_lease().unwrap();
    window.try_lease().unwrap_err();
    let before_write = budget.begin_sample();
    lease.begin_io();
    lease.complete_io();
    assert_eq!(budget.available_bytes(1).unwrap(), 1200);
    let dir = tempfile::tempdir().unwrap();
    let old = std::fs::File::create(dir.path().join("old")).unwrap();
    std::fs::remove_file(dir.path().join("old")).unwrap();
    lease.retire_manifest(old, dir.path()).unwrap();
    assert!(budget.finish_sample(before_write, &[Some(2000), Some(2000)]));
    window
        .try_lease()
        .expect_err("sample begun before retirement cannot authorize reuse");
    sample(&budget, Some(2000), Some(2000));
    assert_eq!(
        budget.available_bytes(1).unwrap(),
        1600,
        "sampling does not refund P escrow"
    );
    let unused = window.try_lease().unwrap();
    drop(unused); // No IO started, so the same prepaid window remains usable.
    drop(window.try_lease().unwrap());
    drop(window);
    assert_eq!(budget.available_bytes(1).unwrap(), 2000);
}

#[test]
fn test_maintenance_window_failed_io_never_refunds_or_reuses_peak() {
    let budget = budget();
    sample(&budget, Some(1000), Some(1000));
    let window = budget
        .reserve_maintenance_window(&[charge(1, 300)], 0)
        .unwrap();
    let mut lease = window.try_lease().unwrap();
    let in_flight_sample = budget.begin_sample();
    lease.begin_io();
    drop(lease);
    assert!(!budget.finish_sample(in_flight_sample, &[Some(1000), Some(1000)]));
    assert!(matches!(
        budget.available_bytes(1),
        Err(BudgetError::UnknownSpace(1))
    ));
    sample(&budget, Some(700), Some(1000));
    assert_eq!(budget.available_bytes(1).unwrap(), 400);
    window
        .try_lease()
        .expect_err("free space cannot replace physical retirement");
    drop(window);
    assert_eq!(budget.available_bytes(1).unwrap(), 700);
}

#[test]
fn test_maintenance_growth_is_atomic_on_independent_devices() {
    let budget = budget();
    sample(&budget, Some(1000), Some(500));
    let window = budget
        .reserve_maintenance_window(&[charge(1, 200), charge(2, 200)], 0)
        .unwrap();
    window
        .grow(&[charge(1, 100), charge(2, 201)], 0)
        .unwrap_err();
    assert_eq!(budget.available_bytes(1).unwrap(), 800);
    assert_eq!(budget.available_bytes(2).unwrap(), 300);
    window.grow(&[charge(1, 100), charge(2, 100)], 0).unwrap();
    assert_eq!(budget.available_bytes(1).unwrap(), 700);
    assert_eq!(budget.available_bytes(2).unwrap(), 200);
}

#[test]
fn test_maintenance_retirement_error_invalidates_samples_without_double_write_debt() {
    let budget = budget();
    sample(&budget, Some(1000), Some(1000));
    let window = budget
        .reserve_maintenance_window(&[charge(1, 300)], 0)
        .unwrap();
    let mut lease = window.try_lease().unwrap();
    lease.begin_io();
    lease.complete_io();
    let sampled_before_retirement = budget.begin_sample();
    let dir = tempfile::tempdir().unwrap();
    let old = std::fs::File::create(dir.path().join("old")).unwrap();
    std::fs::remove_file(dir.path().join("old")).unwrap();
    let missing = dir.path().join("missing");
    lease.retire_manifest(old, &missing).unwrap_err();
    assert!(!budget.finish_sample(sampled_before_retirement, &[Some(1000), Some(1000)]));
    window.retry_manifest_retirement().unwrap_err();
    std::fs::create_dir(&missing).unwrap();
    window.retry_manifest_retirement().unwrap();
    window.try_lease().unwrap_err();
    sample(&budget, Some(700), Some(1000));
    drop(window.try_lease().unwrap());
    assert_eq!(budget.available_bytes(1).unwrap(), 400);
}

#[test]
fn test_maintenance_peak_checked_before_io_and_linked_manifest_is_not_retired() {
    let budget = budget();
    sample(&budget, Some(1000), Some(1000));
    let window = budget
        .reserve_maintenance_window(&[charge(1, 300)], 0)
        .unwrap();
    let mut lease = window.try_lease().unwrap();
    lease.check_write_bound(&[charge(1, 301)]).unwrap_err();
    lease.check_write_bound(&[charge(2, 1)]).unwrap_err();
    lease
        .check_write_bound(&[charge(1, 150), charge(1, 150)])
        .unwrap();
    lease.begin_io();
    lease.complete_io();
    let dir = tempfile::tempdir().unwrap();
    let linked = std::fs::File::create(dir.path().join("still-linked")).unwrap();
    lease.retire_manifest(linked, dir.path()).unwrap_err();
    window
        .retry_manifest_retirement()
        .expect_err("linked old state cannot be repaired by syncing an arbitrary directory");
    sample(&budget, Some(700), Some(1000));
    window.try_lease().unwrap_err();
}

#[test]
fn test_rollover_reuses_original_credit_without_double_full_reservation() {
    let budget = budget();
    sample(&budget, Some(1000), Some(1000));
    let mut original = budget.try_reserve(&[charge(1, 600)], 0).unwrap();
    let fence = budget.require_fresh_sample();
    sample(&budget, Some(1000), Some(1000));
    budget.try_reserve(&[charge(1, 700)], 0).unwrap_err();
    let next = original
        .rollover(&[charge(1, 700)], &[charge(1, 100)], &fence)
        .unwrap();
    assert_eq!(original.charges(), &[charge(1, 100)]);
    assert_eq!(next.charges(), &[charge(1, 700)]);
    assert_eq!(budget.available_bytes(1).unwrap(), 200);
    drop(original);
    assert_eq!(budget.available_bytes(1).unwrap(), 300);
    drop(next);
    assert_eq!(budget.available_bytes(1).unwrap(), 1000);
}

#[test]
fn test_cross_device_rollover_failure_preserves_every_original_charge() {
    let budget = budget();
    sample(&budget, Some(1000), Some(1000));
    let mut original = budget
        .try_reserve(&[charge(1, 600), charge(2, 600)], 0)
        .unwrap();
    let before = original.charges().to_vec();
    let fence = budget.require_fresh_sample();
    sample(&budget, Some(1000), Some(700));
    assert!(matches!(
        original.rollover(
            &[charge(1, 700), charge(2, 700)],
            &[charge(1, 50), charge(2, 50)],
            &fence
        ),
        Err(BudgetError::Exhausted(2))
    ));
    assert_eq!(original.charges(), before.as_slice());
    assert_eq!(budget.available_bytes(1).unwrap(), 400);
    assert_eq!(budget.available_bytes(2).unwrap(), 100);
    let fence = budget.require_fresh_sample();
    sample(&budget, Some(1000), Some(1000));
    let next = original
        .rollover(
            &[charge(1, 350), charge(1, 350), charge(2, 700)],
            &[charge(1, 50), charge(2, 50)],
            &fence,
        )
        .unwrap();
    assert_eq!(next.charges(), &[charge(1, 700), charge(2, 700)]);
    assert_eq!(budget.available_bytes(1).unwrap(), 250);
    assert_eq!(budget.available_bytes(2).unwrap(), 250);
}

#[test]
fn test_rollover_does_not_refund_consumed_io_or_live_tail_baseline() {
    let budget = budget();
    sample(&budget, Some(1000), Some(1000));
    let mut original = budget.try_reserve(&[charge(1, 600)], 0).unwrap();
    original
        .split(&[charge(1, 200)])
        .unwrap()
        .begin_io()
        .complete();
    let fence = budget.require_fresh_sample();
    // The live control tail occupies real bytes in this post-IO observation.
    sample(&budget, Some(500), Some(1000));
    original
        .rollover(&[charge(1, 400)], &[charge(1, 100)], &fence)
        .unwrap_err();
    assert_eq!(original.charges(), &[charge(1, 400)]);
    let fence = budget.require_fresh_sample();
    sample(&budget, Some(800), Some(1000));
    let next = original
        .rollover(&[charge(1, 600)], &[charge(1, 100)], &fence)
        .unwrap();
    assert_eq!(budget.available_bytes(1).unwrap(), 100);
    assert_eq!(next.charges(), &[charge(1, 600)]);
}

#[test]
fn test_rollover_rejects_inflight_sample_and_previous_engine_fence() {
    let budget = budget();
    sample(&budget, Some(1000), Some(1000));
    let mut original = budget.try_reserve(&[charge(1, 500)], 0).unwrap();
    let inflight = budget.begin_sample();
    let fence = budget.require_fresh_sample();
    assert!(budget.finish_sample(inflight, &[Some(1000), Some(1000)]));
    original
        .rollover(&[charge(1, 500)], &[], &fence)
        .unwrap_err();
    assert_eq!(original.charges(), &[charge(1, 500)]);
    let restarted = DiskBudget::new(&[DeviceLimit {
        device: 1,
        minimum_free: 100,
    }])
    .unwrap();
    let foreign = restarted.require_fresh_sample();
    sample(&budget, Some(1000), Some(1000));
    original
        .rollover(&[charge(1, 500)], &[], &foreign)
        .unwrap_err();
    assert_eq!(original.charges(), &[charge(1, 500)]);
}

#[test]
fn test_rollover_cannot_hide_other_pending_deficit_with_saturated_free_space() {
    let budget = budget();
    sample(&budget, Some(2000), Some(1000));
    let mut original = budget.try_reserve(&[charge(1, 500)], 0).unwrap();
    let other = budget.try_reserve(&[charge(1, 1000)], 0).unwrap();
    let fence = budget.require_fresh_sample();
    sample(&budget, Some(700), Some(1000));
    assert_eq!(budget.available_bytes(1).unwrap(), 0);
    original
        .rollover(&[charge(1, 100)], &[], &fence)
        .unwrap_err();
    assert_eq!(original.charges(), &[charge(1, 500)]);
    drop(other);
}
